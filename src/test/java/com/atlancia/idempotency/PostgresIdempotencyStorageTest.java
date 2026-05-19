package com.atlancia.idempotency;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@Testcontainers
class PostgresIdempotencyStorageTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    private IdempotencyStorage storage;

    @BeforeEach
    void setUp() throws SQLException {
        storage = new PostgresIdempotencyStorage(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
        try (var conn = openConnection(); var stmt = conn.createStatement()) {
            stmt.execute("TRUNCATE idempotency_locks, idempotency_results");
        }
    }

    private Connection openConnection() throws SQLException {
        return DriverManager.getConnection(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
    }

    @Test
    void store_afterLockExpiry_overwritesResultFromNewHolder() throws InterruptedException {
        var aResult = new IdempotencyResult("\"response-from-A\"", "java.lang.String");
        var bResult = new IdempotencyResult("\"response-from-B\"", "java.lang.String");

        storage.acquireLock("shared-key", Duration.ofSeconds(1));
        Thread.sleep(1500);

        String tokenB = storage.acquireLock("shared-key", Duration.ofSeconds(10));
        assertThat(tokenB).isNotNull();
        storage.store("shared-key", bResult, Duration.ofHours(1));

        storage.store("shared-key", aResult, Duration.ofHours(1));

        assertThat(storage.get("shared-key")).contains(bResult);
    }

    private static class PostgresIdempotencyStorage implements IdempotencyStorage {

        private final String url;
        private final String user;
        private final String password;

        PostgresIdempotencyStorage(String url, String user, String password) throws SQLException {
            this.url = url;
            this.user = user;
            this.password = password;
            try (var conn = open(); var stmt = conn.createStatement()) {
                stmt.execute("""
                        CREATE TABLE IF NOT EXISTS idempotency_locks (
                            key TEXT PRIMARY KEY,
                            token TEXT NOT NULL,
                            expires_at BIGINT NOT NULL
                        )
                        """);
                stmt.execute("""
                        CREATE TABLE IF NOT EXISTS idempotency_results (
                            key TEXT PRIMARY KEY,
                            body TEXT,
                            type_name TEXT,
                            expires_at BIGINT NOT NULL
                        )
                        """);
            }
        }

        private Connection open() throws SQLException {
            return DriverManager.getConnection(url, user, password);
        }

        @Override
        public Optional<IdempotencyResult> get(String key) {
            try (var conn = open();
                 var ps = conn.prepareStatement(
                         "SELECT body, type_name FROM idempotency_results WHERE key = ? AND expires_at > ?")) {
                ps.setString(1, key);
                ps.setLong(2, System.currentTimeMillis());
                var rs = ps.executeQuery();
                if (rs.next()) {
                    return Optional.of(new IdempotencyResult(
                            rs.getString("body"), rs.getString("type_name")));
                }
                return Optional.empty();
            } catch (SQLException e) {
                throw new RuntimeException(e);
            }
        }

        @Override
        public String acquireLock(String key, Duration lockTtl) {
            String token = UUID.randomUUID().toString();
            long expiresAt = System.currentTimeMillis() + lockTtl.toMillis();
            try (var conn = open()) {
                try (var ps = conn.prepareStatement(
                        "DELETE FROM idempotency_locks WHERE key = ? AND expires_at < ?")) {
                    ps.setString(1, key);
                    ps.setLong(2, System.currentTimeMillis());
                    ps.executeUpdate();
                }
                try (var ps = conn.prepareStatement(
                        "INSERT INTO idempotency_locks (key, token, expires_at) VALUES (?, ?, ?) ON CONFLICT DO NOTHING")) {
                    ps.setString(1, key);
                    ps.setString(2, token);
                    ps.setLong(3, expiresAt);
                    return ps.executeUpdate() > 0 ? token : null;
                }
            } catch (SQLException e) {
                throw new RuntimeException(e);
            }
        }

        @Override
        public void store(String key, IdempotencyResult result, Duration ttl) {
            long expiresAt = System.currentTimeMillis() + ttl.toMillis();
            try (var conn = open();
                 var ps = conn.prepareStatement("""
                         INSERT INTO idempotency_results (key, body, type_name, expires_at)
                         VALUES (?, ?, ?, ?)
                         ON CONFLICT (key) DO UPDATE
                           SET body = EXCLUDED.body,
                               type_name = EXCLUDED.type_name,
                               expires_at = EXCLUDED.expires_at
                         """)) {
                ps.setString(1, key);
                ps.setString(2, result.body());
                ps.setString(3, result.typeName());
                ps.setLong(4, expiresAt);
                ps.executeUpdate();
            } catch (SQLException e) {
                throw new RuntimeException(e);
            }
        }

        @Override
        public void releaseLock(String key, String lockToken) {
            try (var conn = open();
                 var ps = conn.prepareStatement(
                         "DELETE FROM idempotency_locks WHERE key = ? AND token = ?")) {
                ps.setString(1, key);
                ps.setString(2, lockToken);
                ps.executeUpdate();
            } catch (SQLException e) {
                throw new RuntimeException(e);
            }
        }
    }
}
