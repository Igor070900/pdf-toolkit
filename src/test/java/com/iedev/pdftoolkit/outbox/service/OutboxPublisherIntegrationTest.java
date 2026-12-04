package com.iedev.pdftoolkit.outbox.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.iedev.pdftoolkit.kafka.event.ConversionResultEvent;
import com.iedev.pdftoolkit.kafka.event.ConversionStatus;
import com.iedev.pdftoolkit.kafka.event.ConvertedFile;
import com.iedev.pdftoolkit.kafka.event.SkippedFile;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(properties = {
        "pdf-toolkit.outbox.poll-interval=1h",
        "pdf-toolkit.outbox.reservation-duration=1m",
        "eureka.client.enabled=false"
})
@Testcontainers
class OutboxPublisherIntegrationTest {

    private static final String RESULT_TOPIC = "pdf-conversion-results";

    @Container
    static final PostgreSQLContainer<?> postgres =
            new PostgreSQLContainer<>("postgres:18.6");

    @Container
    static final KafkaContainer kafka =
            new KafkaContainer(
                    DockerImageName.parse("apache/kafka:4.1.1")
            );

    @Autowired
    private OutboxPublisher outboxPublisher;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    private final ObjectMapper objectMapper = JsonMapper.builder()
            .addModule(new JavaTimeModule())
            .build();

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);

        registry.add(
                "spring.kafka.bootstrap-servers",
                kafka::getBootstrapServers
        );

        registry.add("s3.endpoint", () -> "http://localhost:9000");
        registry.add("s3.access-key", () -> "test-access-key");
        registry.add("s3.secret-key", () -> "test-secret-key");
        registry.add("s3.region", () -> "us-east-1");
    }

    @Test
    void shouldPublishOutboxEventToKafkaAndMarkItAsPublished()
            throws Exception {

        UUID outboxEventId = UUID.randomUUID();
        UUID correlationId = UUID.randomUUID();
        UUID jobId = UUID.randomUUID();
        OffsetDateTime completedAt = OffsetDateTime.now();

        ConversionResultEvent expectedEvent = new ConversionResultEvent(
                outboxEventId,
                correlationId,
                ConversionStatus.COMPLETED,
                List.of(
                        new ConvertedFile(
                                "converted-files",
                                "results/test.pdf",
                                "test.pdf"
                        )
                ),
                List.of(
                        new SkippedFile(
                                "unsupported.doc",
                                "Unsupported file type"
                        )
                ),
                null,
                completedAt
        );

        insertOutboxEvent(jobId, correlationId, outboxEventId, expectedEvent);

        try (KafkaConsumer<String, String> consumer =
                     createKafkaConsumer()) {

            consumer.subscribe(List.of(RESULT_TOPIC));

            outboxPublisher.publishBatch();

            ConsumerRecord<String, String> receivedRecord =
                    receiveRecord(consumer);

            assertThat(receivedRecord).isNotNull();
            assertThat(receivedRecord.key())
                    .isEqualTo(outboxEventId.toString());

            JsonNode actualPayload =
                    objectMapper.readTree(receivedRecord.value());

            JsonNode expectedPayload =
                    objectMapper.readTree(
                            objectMapper.writeValueAsString(expectedEvent)
                    );

            assertThat(actualPayload).isEqualTo(expectedPayload);
        }

        Map<String, Object> outboxState = jdbcTemplate.queryForMap(
                """
                SELECT published_at, locked_until, lock_token
                FROM outbox_events
                WHERE event_id = ?
                """,
                outboxEventId
        );

        assertThat(outboxState.get("published_at")).isNotNull();
        assertThat(outboxState.get("locked_until")).isNull();
        assertThat(outboxState.get("lock_token")).isNull();
    }

    private void insertOutboxEvent(
            UUID jobId,
            UUID correlationId,
            UUID outboxEventId,
            ConversionResultEvent event
    ) throws Exception {

        jdbcTemplate.update(
                "INSERT INTO inbox (event_id) VALUES (?)",
                correlationId
        );

        jdbcTemplate.update(
                """
                INSERT INTO conversion_jobs (
                    job_id,
                    event_id,
                    input_bucket,
                    input_object_key,
                    file_name,
                    status
                )
                VALUES (?, ?, 'test-bucket', 'input/test.txt',
                        'test.txt', 'COMPLETED')
                """,
                jobId,
                correlationId
        );

        String payload = objectMapper.writeValueAsString(event);

        jdbcTemplate.update(
                """
                INSERT INTO outbox_events (
                    event_id,
                    job_id,
                    payload
                )
                VALUES (?, ?, CAST(? AS jsonb))
                """,
                outboxEventId,
                jobId,
                payload
        );
    }

    private KafkaConsumer<String, String> createKafkaConsumer() {
        Map<String, Object> properties = new HashMap<>();

        properties.put(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                kafka.getBootstrapServers()
        );
        properties.put(
                ConsumerConfig.GROUP_ID_CONFIG,
                "outbox-integration-test-" + UUID.randomUUID()
        );
        properties.put(
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class
        );
        properties.put(
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class
        );
        properties.put(
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
                "earliest"
        );
        properties.put(
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG,
                false
        );

        return new KafkaConsumer<>(properties);
    }

    private ConsumerRecord<String, String> receiveRecord(
            KafkaConsumer<String, String> consumer
    ) {
        long deadline = System.nanoTime()
                        + Duration.ofSeconds(15).toNanos();

        while (System.nanoTime() < deadline) {
            var records = consumer.poll(Duration.ofMillis(500));

            if (!records.isEmpty()) {
                return records.iterator().next();
            }
        }

        throw new AssertionError(
                "Kafka did not receive the expected conversion result event"
        );
    }
}