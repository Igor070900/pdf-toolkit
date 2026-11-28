package com.iedev.pdftoolkit.job.service;

import com.iedev.pdftoolkit.config.WorkerProperties;
import com.iedev.pdftoolkit.converter.ConversionResult;
import com.iedev.pdftoolkit.converter.ConvertedFileResult;
import com.iedev.pdftoolkit.job.JobStatus;
import com.iedev.pdftoolkit.job.entity.ConversionJobEntity;
import com.iedev.pdftoolkit.job.exception.LeaseLostException;
import com.iedev.pdftoolkit.job.repository.ConversionJobRepository;
import com.iedev.pdftoolkit.kafka.event.ConversionStatus;
import com.iedev.pdftoolkit.kafka.event.SkippedFile;
import com.iedev.pdftoolkit.outbox.entity.OutboxEventEntity;
import com.iedev.pdftoolkit.outbox.repository.OutboxEventRepository;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.boot.test.autoconfigure.orm.jpa.TestEntityManager;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.nio.file.Path;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;

@DataJpaTest
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@Testcontainers
@EnableConfigurationProperties(WorkerProperties.class)
@Import(JobService.class)
public class JobServiceTest {

    @Container
    static final PostgreSQLContainer<?> postgres =
            new PostgreSQLContainer<>("postgres:18.6");

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
    }

    @Autowired
    private JobService jobService;

    @Autowired
    private ConversionJobRepository conversionJobRepository;

    @MockitoSpyBean
    private OutboxEventRepository outboxEventRepository;

    @Autowired
    private TestEntityManager entityManager;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private PlatformTransactionManager transactionManager;

    @Autowired
    private WorkerProperties workerProperties;

    @Test
    public void shouldRenewLease() {
        createJob();

        ConversionJobEntity claimedJob = jobService.claimNextJob(Duration.ofMinutes(15))
                .orElseThrow();

        UUID jobId = claimedJob.getJobId();
        UUID lockToken = claimedJob.getLockToken();
        OffsetDateTime originalLockedUntil = claimedJob.getLockedUntil();

        boolean renewed = jobService.renewLease(
                jobId,
                lockToken,
                Duration.ofMinutes(30)
        );

        assertTrue(renewed);

        entityManager.clear();

        ConversionJobEntity updatedJob = conversionJobRepository.findById(jobId)
                .orElseThrow();

        assertTrue(updatedJob.getLockedUntil().isAfter(originalLockedUntil));
    }

    @Test
    public void shouldNotRenewLeaseWithInvalidToken() {
        createJob();

        ConversionJobEntity claimedJob = jobService.claimNextJob(Duration.ofMinutes(15))
                .orElseThrow();

        boolean renewed = jobService.renewLease(
                claimedJob.getJobId(),
                UUID.randomUUID(),
                Duration.ofMinutes(30)
        );

        assertFalse(renewed);
    }

    @Test
    public void shouldCompleteJob() {
        createJob();

        ConversionJobEntity claimedJob = jobService.claimNextJob(Duration.ofMinutes(15))
                .orElseThrow();

        ConversionResult conversionResult = new ConversionResult(
                List.of(
                        new ConvertedFileResult(
                                Path.of("/tmp/sample.pdf"),
                                "test-bucket",
                                "converted/test/sample.pdf",
                                "sample.pdf"
                        )
                ),
                List.of(
                        new SkippedFile(
                                "unsupported.docx",
                                "Unsupported file type"
                        )
                )
        );

        jobService.completeJob(
                claimedJob.getJobId(),
                claimedJob.getLockToken(),
                conversionResult
        );

        entityManager.flush();
        entityManager.clear();

        ConversionJobEntity completedJob = conversionJobRepository
                .findById(claimedJob.getJobId())
                .orElseThrow();

        assertEquals(JobStatus.COMPLETED, completedJob.getStatus());
        assertNotNull(completedJob.getCompletedAt());
        assertNull(completedJob.getLockedUntil());
        assertNull(completedJob.getLockToken());

        OutboxEventEntity outboxEvent = outboxEventRepository.findAll()
                .stream()
                .filter(event -> event.getJobId().equals(claimedJob.getJobId()))
                .findFirst()
                .orElseThrow();

        assertNotNull(outboxEvent.getEventId());
        assertNotNull(outboxEvent.getCreatedAt());
        assertNull(outboxEvent.getPublishedAt());

        assertEquals(claimedJob.getEventId(), outboxEvent.getPayload().correlationId());
        assertEquals(ConversionStatus.COMPLETED, outboxEvent.getPayload().status());

        assertEquals(1, outboxEvent.getPayload().files().size());
        assertEquals("test-bucket", outboxEvent.getPayload().files().get(0).bucket());
        assertEquals(
                "converted/test/sample.pdf",
                outboxEvent.getPayload().files().get(0).objectKey()
        );
        assertEquals("sample.pdf", outboxEvent.getPayload().files().get(0).fileName());

        assertEquals(1, outboxEvent.getPayload().skippedFiles().size());
        assertEquals(
                "unsupported.docx",
                outboxEvent.getPayload().skippedFiles().get(0).fileName()
        );
        assertEquals(
                "Unsupported file type",
                outboxEvent.getPayload().skippedFiles().get(0).reason()
        );
        assertNull(outboxEvent.getPayload().errorMessage());
    }

    @Test
    public void shouldThrowExceptionWhenCompletingJobWithInvalidToken() {
        createJob();

        ConversionJobEntity claimedJob = jobService.claimNextJob(Duration.ofMinutes(15))
                .orElseThrow();

        assertThrows(
                LeaseLostException.class,
                () -> jobService.completeJob(
                        claimedJob.getJobId(),
                        UUID.randomUUID(),
                        new ConversionResult(List.of(), List.of())
                )
        );
    }

    @Test
    public void shouldScheduleRetryWhenAttemptsNotExhausted() {
        createJob();

        ConversionJobEntity claimedJob = jobService.claimNextJob(Duration.ofMinutes(15))
                .orElseThrow();

        jobService.retryOrFailJob(
                claimedJob.getJobId(),
                claimedJob.getLockToken(),
                "Temporary storage error",
                3,
                Duration.ofSeconds(30),
                Duration.ofMinutes(5)
        );

        entityManager.flush();
        entityManager.clear();

        ConversionJobEntity retriedJob = conversionJobRepository
                .findById(claimedJob.getJobId())
                .orElseThrow();

        assertEquals(JobStatus.PENDING, retriedJob.getStatus());
        assertEquals(1, retriedJob.getAttemptCount());
        assertEquals("Temporary storage error", retriedJob.getErrorMessage());
        assertNotNull(retriedJob.getNextAttemptAt());
        assertNull(retriedJob.getCompletedAt());
        assertNull(retriedJob.getLockedUntil());
        assertNull(retriedJob.getLockToken());
    }

    @Test
    public void shouldFailJobWhenAttemptsExhausted() {
        createJob();

        ConversionJobEntity claimedJob = jobService.claimNextJob(Duration.ofMinutes(15))
                .orElseThrow();

        jobService.retryOrFailJob(
                claimedJob.getJobId(),
                claimedJob.getLockToken(),
                "Maximum attempts reached",
                1,
                Duration.ofSeconds(30),
                Duration.ofMinutes(5)
        );

        entityManager.flush();
        entityManager.clear();

        ConversionJobEntity failedJob = conversionJobRepository
                .findById(claimedJob.getJobId())
                .orElseThrow();

        assertEquals(JobStatus.FAILED, failedJob.getStatus());
        assertNotNull(failedJob.getCompletedAt());
        assertEquals("Maximum attempts reached", failedJob.getErrorMessage());
        assertNull(failedJob.getLockedUntil());
        assertNull(failedJob.getLockToken());
        assertNull(failedJob.getNextAttemptAt());
    }

    @Test
    public void shouldReclaimJobWhenLeaseExpired() {
        createJob();

        ConversionJobEntity firstClaim = jobService.claimNextJob(Duration.ofMinutes(15))
                .orElseThrow();

        UUID oldLockToken = firstClaim.getLockToken();
        entityManager.flush();

        jdbcTemplate.update("""
                UPDATE conversion_jobs
                SET locked_until = NOW() - INTERVAL '1 minute'
                WHERE job_id = ?
                """, firstClaim.getJobId());

        entityManager.clear();

        ConversionJobEntity secondClaim = jobService.claimNextJob(Duration.ofMinutes(15))
                .orElseThrow();

        assertEquals(firstClaim.getJobId(), secondClaim.getJobId());
        assertEquals(2, secondClaim.getAttemptCount());
        assertNotEquals(oldLockToken, secondClaim.getLockToken());
        assertEquals(JobStatus.PROCESSING, secondClaim.getStatus());
        assertTrue(secondClaim.getLockedUntil().isAfter(OffsetDateTime.now()));
    }

    @Test
    public void shouldFailJobWhenLeaseExpiredAndAttemptsExhausted() {
        createJob();

        ConversionJobEntity claimedJob = jobService.claimNextJob(Duration.ofMinutes(15))
                .orElseThrow();

        entityManager.flush();

        jdbcTemplate.update("""
                UPDATE conversion_jobs
                SET attempt_count = 3,
                    locked_until = NOW() - INTERVAL '1 minute'
                WHERE job_id = ?
                """, claimedJob.getJobId());

        entityManager.clear();

        Optional<ConversionJobEntity> nextJob =
                jobService.claimNextJob(Duration.ofMinutes(15));

        assertTrue(nextJob.isEmpty());

        entityManager.clear();

        ConversionJobEntity failedJob = conversionJobRepository
                .findById(claimedJob.getJobId())
                .orElseThrow();

        assertEquals(JobStatus.FAILED, failedJob.getStatus());
        assertNotNull(failedJob.getCompletedAt());
        assertNull(failedJob.getLockedUntil());
        assertNull(failedJob.getLockToken());
    }

    @Test
    public void shouldThrowExceptionWhenRetryingJobWithInvalidToken() {
        createJob();

        ConversionJobEntity claimedJob = jobService.claimNextJob(Duration.ofMinutes(15))
                .orElseThrow();

        assertThrows(
                LeaseLostException.class,
                () -> jobService.retryOrFailJob(
                        claimedJob.getJobId(),
                        UUID.randomUUID(),
                        "Temporary error",
                        3,
                        Duration.ofSeconds(30),
                        Duration.ofMinutes(5)
                )
        );
    }

    @Test
    public void shouldThrowExceptionWhenFailingJobWithInvalidToken() {
        createJob();

        ConversionJobEntity claimedJob = jobService.claimNextJob(Duration.ofMinutes(15))
                .orElseThrow();

        assertThrows(
                LeaseLostException.class,
                () -> jobService.failJob(
                        claimedJob.getJobId(),
                        UUID.randomUUID(),
                        "Invalid file"
                )
        );
    }

    @Test
    public void shouldRejectCompletionWhenLeaseExpired() {
        createJob();

        ConversionJobEntity claimedJob = jobService.claimNextJob(Duration.ofMinutes(15))
                .orElseThrow();

        jdbcTemplate.update("""
                UPDATE conversion_jobs
                SET locked_until = NOW() - INTERVAL '1 minute'
                WHERE job_id = ?
                """, claimedJob.getJobId());

        entityManager.clear();

        assertThrows(
                LeaseLostException.class,
                () -> jobService.completeJob(
                        claimedJob.getJobId(),
                        claimedJob.getLockToken(),
                        new ConversionResult(List.of(), List.of())
                )
        );
    }

    @Test
    @Transactional(propagation = Propagation.NOT_SUPPORTED)
    public void shouldRollbackJobCompletionWhenOutboxSaveFails() {
        UUID eventId = UUID.randomUUID();
        createJob(eventId);

        ConversionJobEntity claimedJob = jobService.claimNextJob(
                workerProperties.getLeaseDuration()
        ).orElseThrow();

        ConversionResult conversionResult = new ConversionResult(
                List.of(new ConvertedFileResult(
                        Path.of("/tmp/sample.pdf"),
                        "test-bucket",
                        "converted/sample.pdf",
                        "sample.pdf"
                )),
                List.of()
        );

        doThrow(new RuntimeException("Outbox save failed"))
                .when(outboxEventRepository)
                .save(any(OutboxEventEntity.class));

        assertThrows(
                RuntimeException.class,
                () -> jobService.completeJob(
                        claimedJob.getJobId(),
                        claimedJob.getLockToken(),
                        conversionResult
                )
        );

        String status = jdbcTemplate.queryForObject(
                "SELECT status FROM conversion_jobs WHERE job_id = ?",
                String.class,
                claimedJob.getJobId()
        );

        assertEquals("PROCESSING", status);

        Integer outboxCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM outbox_events WHERE job_id = ?",
                Integer.class,
                claimedJob.getJobId()
        );

        assertEquals(0, outboxCount.intValue());
    }

    private ConversionJobEntity createJob() {
        return createJob(UUID.randomUUID());
    }

    private ConversionJobEntity createJob(UUID eventId) {
        jdbcTemplate.update(
                "INSERT INTO inbox (event_id) VALUES (?)",
                eventId
        );

        ConversionJobEntity job = new ConversionJobEntity(
                eventId,
                "test-bucket",
                "uploads/sample.txt",
                "sample.txt"
        );

        return conversionJobRepository.saveAndFlush(job);
    }
}