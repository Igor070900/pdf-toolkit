package com.iedev.pdftoolkit.outbox.repository;

import com.iedev.pdftoolkit.outbox.entity.OutboxEventEntity;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@DataJpaTest
@Testcontainers
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
class OutboxEventRepositoryTest {

    @Container
    static final PostgreSQLContainer<?> postgres =
            new PostgreSQLContainer<>("postgres:18.6");

    @Autowired
    private OutboxEventRepository repository;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
    }

    @Test
    void shouldReturnOnlyAvailableEventsInCreatedAtOrder() {
        Instant now = Instant.now();

        UUID firstAvailable = insertOutboxEvent(
                now.minusSeconds(40), null, null, null
        );

        insertOutboxEvent(
                now.minusSeconds(30),
                null,
                now.plusSeconds(60),
                null
        );

        insertOutboxEvent(
                now.minusSeconds(20),
                now.minusSeconds(10),
                null,
                null
        );

        UUID expiredReservation = insertOutboxEvent(
                now.minusSeconds(15),
                null,
                now.minusSeconds(10),
                null
        );

        UUID lastAvailable = insertOutboxEvent(
                now.minusSeconds(5), null, null, null
        );

        List<OutboxEventEntity> events =
                repository.findAvailableForReservation(10);

        assertThat(events)
                .extracting(OutboxEventEntity::getEventId)
                .containsExactly(
                        firstAvailable,
                        expiredReservation,
                        lastAvailable
                );
    }

    private UUID insertOutboxEvent(
            Instant createdAt,
            Instant publishedAt,
            Instant lockedUntil,
            UUID lockToken
    ) {
        UUID inboxEventId = UUID.randomUUID();
        UUID jobId = UUID.randomUUID();
        UUID outboxEventId = UUID.randomUUID();

        jdbcTemplate.update(
                "INSERT INTO inbox (event_id) VALUES (?)",
                inboxEventId
        );

        jdbcTemplate.update("""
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
                inboxEventId
        );

        String payload = """
                {
                    "eventId": "%s",
                    "correlationId": "%s",
                    "status": "COMPLETED",
                    "files": [],
                    "skippedFiles": [],
                    "errorMessage": null
                }
                """.formatted(outboxEventId, inboxEventId);

        jdbcTemplate.update("""
                INSERT INTO outbox_events (
                    event_id,
                    job_id,
                    payload,
                    created_at,
                    published_at,
                    locked_until,
                    lock_token
                )
                VALUES (?, ?, CAST(? AS jsonb), ?, ?, ?, ?)
                """,
                outboxEventId,
                jobId,
                payload,
                Timestamp.from(createdAt),
                publishedAt == null ? null : Timestamp.from(publishedAt),
                lockedUntil == null ? null : Timestamp.from(lockedUntil),
                lockToken
        );

        return outboxEventId;
    }

    @Test
    void shouldMarkEventAsPublishedAndClearReservation() {
        UUID lockToken = UUID.randomUUID();
        UUID eventId = insertOutboxEvent(
                Instant.now(),
                null,
                Instant.now().plusSeconds(60),
                lockToken
        );

        int updated = repository.markAsPublishedIfReserved(eventId, lockToken);

        assertThat(updated).isEqualTo(1);

        jdbcTemplate.queryForMap(
                """
                SELECT published_at, lock_token, locked_until
                FROM outbox_events
                WHERE event_id = ?
                """,
                eventId
        ).forEach((key, value) -> {
            if ("published_at".equals(key)) {
                assertThat(value).isNotNull();
            } else {
                assertThat(value).isNull();
            }
        });
    }

    @Test
    void shouldNotMarkEventAsPublishedWithWrongLockToken() {
        UUID lockToken = UUID.randomUUID();
        UUID eventId = insertOutboxEvent(
                Instant.now(),
                null,
                Instant.now().plusSeconds(60),
                lockToken
        );

        int updated = repository.markAsPublishedIfReserved(
                eventId,
                UUID.randomUUID()
        );

        assertThat(updated).isZero();

        Integer unpublishedCount = jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM outbox_events
                WHERE event_id = ?
                  AND published_at IS NULL
                  AND lock_token = ?
                """,
                Integer.class,
                eventId,
                lockToken
        );

        assertThat(unpublishedCount).isEqualTo(1);
    }


}