package com.atlancia.idempotency;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.*;

import java.net.URI;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@Testcontainers
class DynamoDbIdempotencyStorageTest {

    @Container
    static GenericContainer<?> dynamo = new GenericContainer<>("amazon/dynamodb-local:latest")
            .withExposedPorts(8000);

    private IdempotencyStorage storage;

    @BeforeEach
    void setUp() {
        var client = DynamoDbClient.builder()
                .endpointOverride(URI.create(
                        "http://" + dynamo.getHost() + ":" + dynamo.getMappedPort(8000)))
                .region(Region.US_EAST_1)
                .credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create("test", "test")))
                .httpClient(UrlConnectionHttpClient.builder().build())
                .build();
        storage = new DynamoDbIdempotencyStorage(client);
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

    private static class DynamoDbIdempotencyStorage implements IdempotencyStorage {

        private static final String TABLE = "idempotency";
        private final DynamoDbClient client;

        DynamoDbIdempotencyStorage(DynamoDbClient client) {
            this.client = client;
            client.createTable(r -> r
                    .tableName(TABLE)
                    .keySchema(KeySchemaElement.builder()
                            .attributeName("pk").keyType(KeyType.HASH).build())
                    .attributeDefinitions(AttributeDefinition.builder()
                            .attributeName("pk").attributeType(ScalarAttributeType.S).build())
                    .billingMode(BillingMode.PAY_PER_REQUEST));
        }

        @Override
        public Optional<IdempotencyResult> get(String key) {
            var response = client.getItem(r -> r
                    .tableName(TABLE)
                    .key(Map.of("pk", AttributeValue.fromS("result#" + key))));
            if (!response.hasItem() || response.item().isEmpty()) return Optional.empty();
            var item = response.item();
            if (Long.parseLong(item.get("expires_at").n()) < System.currentTimeMillis()) {
                return Optional.empty();
            }
            return Optional.of(new IdempotencyResult(
                    item.get("body").s(), item.get("type_name").s()));
        }

        @Override
        public String acquireLock(String key, Duration lockTtl) {
            String token = UUID.randomUUID().toString();
            long expiresAt = System.currentTimeMillis() + lockTtl.toMillis();
            try {
                client.putItem(r -> r
                        .tableName(TABLE)
                        .item(Map.of(
                                "pk", AttributeValue.fromS("lock#" + key),
                                "token", AttributeValue.fromS(token),
                                "expires_at", AttributeValue.fromN(String.valueOf(expiresAt))
                        ))
                        .conditionExpression("attribute_not_exists(pk) OR expires_at < :now")
                        .expressionAttributeValues(Map.of(
                                ":now", AttributeValue.fromN(String.valueOf(System.currentTimeMillis()))
                        )));
                return token;
            } catch (ConditionalCheckFailedException e) {
                return null;
            }
        }

        @Override
        public void store(String key, IdempotencyResult result, Duration ttl) {
            long expiresAt = System.currentTimeMillis() + ttl.toMillis();
            client.putItem(r -> r
                    .tableName(TABLE)
                    .item(Map.of(
                            "pk", AttributeValue.fromS("result#" + key),
                            "body", AttributeValue.fromS(result.body()),
                            "type_name", AttributeValue.fromS(result.typeName()),
                            "expires_at", AttributeValue.fromN(String.valueOf(expiresAt))
                    )));
        }

        @Override
        public void releaseLock(String key, String lockToken) {
            try {
                client.deleteItem(r -> r
                        .tableName(TABLE)
                        .key(Map.of("pk", AttributeValue.fromS("lock#" + key)))
                        .conditionExpression("token = :t")
                        .expressionAttributeValues(Map.of(
                                ":t", AttributeValue.fromS(lockToken)
                        )));
            } catch (ConditionalCheckFailedException e) {
                // token mismatch — not our lock
            }
        }
    }
}
