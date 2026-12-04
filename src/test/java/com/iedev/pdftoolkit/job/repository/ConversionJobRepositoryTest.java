package com.iedev.pdftoolkit.job.repository;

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
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@DataJpaTest
@Testcontainers
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
class ConversionJobRepositoryTest {

    private static final int MAX_ATTEMPTS = 3;

    @Container
    static final PostgreSQLContainer<?> postgres =
            new PostgreSQLContainer<>("postgres:18.6");

    @Autowired
    private ConversionJobRepository repository;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
    }

    @Test
    void shouldFailExhaustedJobsAndCreateOutboxEvents() {
        UUID expiredJobEventId = insertJob(
                "PROCESSING",
                MAX_ATTEMPTS,
                Instant.now().minusSeconds(60)
        );

        UUID unlockedJobEventId = insertJob(
                "PROCESSING",
                MAX_ATTEMPTS,
                null
        );

        int updated = repository.failExhaustedJobs(MAX_ATTEMPTS);

        assertThat(updated).isEqualTo(2);

        assertFailedJobAndOutboxEvent(expiredJobEventId);
        assertFailedJobAndOutboxEvent(unlockedJobEventId);
    }

    @Test
    void shouldNotCreateDuplicateOutboxEventsWhenCalledAgain() {
        UUID eventId = insertJob(
                "PROCESSING",
                MAX_ATTEMPTS,
                Instant.now().minusSeconds(60)
        );

        int firstCallResult = repository.failExhaustedJobs(MAX_ATTEMPTS);
        int secondCallResult = repository.failExhaustedJobs(MAX_ATTEMPTS);

        assertThat(firstCallResult).isEqualTo(1);
        assertThat(secondCallResult).isZero();

        Integer outboxCount = jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM outbox_events oe
                JOIN conversion_jobs cj ON cj.job_id = oe.job_id
                WHERE cj.event_id = ?
                """,
                Integer.class,
                eventId
        );

        assertThat(outboxCount).isEqualTo(1);
    }

    @Test
    void shouldNotFailJobsThatAreNotEligible() {
        UUID activeLeaseEventId = insertJob(
                "PROCESSING",
                MAX_ATTEMPTS,
                Instant.now().plusSeconds(60)
        );

        UUID insufficientAttemptsEventId = insertJob(
                "PROCESSING",
                MAX_ATTEMPTS - 1,
                Instant.now().minusSeconds(60)
        );

        UUID pendingJobEventId = insertJob(
                "PENDING",
                MAX_ATTEMPTS,
                null
        );

        int updated = repository.failExhaustedJobs(MAX_ATTEMPTS);

        assertThat(updated).isZero();

        assertJobStatus(activeLeaseEventId, "PROCESSING");
        assertJobStatus(insufficientAttemptsEventId, "PROCESSING");
        assertJobStatus(pendingJobEventId, "PENDING");

        Integer outboxCount = jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM outbox_events
                """,
                Integer.class
        );

        assertThat(outboxCount).isZero();
    }

    private UUID insertJob(
            String status,
            int attemptCount,
            Instant lockedUntil
    ) {
        UUID eventId = UUID.randomUUID();

        jdbcTemplate.update(
                "INSERT INTO inbox (event_id) VALUES (?)",
                eventId
        );

        jdbcTemplate.update(
                """
                INSERT INTO conversion_jobs (
                    job_id,
                    event_id,
                    input_bucket,
                    input_object_key,
                    file_name,
                    status,
                    attempt_count,
                    locked_until,
                    lock_token
                )
                VALUES (?, ?, 'test-bucket', 'input/test.txt',
                        'test.txt', ?, ?, ?, ?)
                """,
                UUID.randomUUID(),
                eventId,
                status,
                attemptCount,
                lockedUntil == null ? null : Timestamp.from(lockedUntil),
                lockedUntil == null ? null : UUID.randomUUID()
        );

        return eventId;
    }

    private void assertFailedJobAndOutboxEvent(UUID correlationId) {
        jdbcTemplate.queryForMap(
                """
                SELECT status, error_message, completed_at,
                       locked_until, lock_token, next_attempt_at
                FROM conversion_jobs
                WHERE event_id = ?
                """,
                correlationId
        ).forEach((key, value) -> {
            switch (key) {
                case "status" ->
                        assertThat(value).isEqualTo("FAILED");
                case "error_message" ->
                        assertThat(value)
                                .isEqualTo("Maximum processing attempts exceeded");
                case "completed_at" ->
                        assertThat(value).isNotNull();
                case "locked_until", "lock_token", "next_attempt_at" ->
                        assertThat(value).isNull();
            }
        });

        jdbcTemplate.queryForMap(
                """
                SELECT
                    payload ->> 'status' AS status,
                    payload ->> 'correlationId' AS correlation_id,
                    payload ->> 'errorMessage' AS error_message,
                    payload ->> 'completedAt' AS completed_at,
                    payload -> 'files' AS files,
                    payload -> 'skippedFiles' AS skipped_files,
                    payload ->> 'eventId' AS event_id
                FROM outbox_events
                WHERE job_id = (
                    SELECT job_id
                    FROM conversion_jobs
                    WHERE event_id = ?
                )
                """,
                correlationId
        ).forEach((key, value) -> {
            switch (key) {
                case "status" ->
                        assertThat(value).isEqualTo("FAILED");
                case "correlation_id" ->
                        assertThat(value).isEqualTo(correlationId.toString());
                case "error_message" ->
                        assertThat(value)
                                .isEqualTo("Maximum processing attempts exceeded");
                case "completed_at" ->
                        assertThat(value).isNotNull();
                case "files", "skipped_files" ->
                        assertThat(value.toString()).isEqualTo("[]");
                case "event_id" ->
                        assertThat(value).isNotNull();
            }
        });
    }

    private void assertJobStatus(UUID eventId, String expectedStatus) {
        String actualStatus = jdbcTemplate.queryForObject(
                """
                SELECT status
                FROM conversion_jobs
                WHERE event_id = ?
                """,
                String.class,
                eventId
        );

        assertThat(actualStatus).isEqualTo(expectedStatus);
    }
}