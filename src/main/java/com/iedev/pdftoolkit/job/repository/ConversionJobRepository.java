package com.iedev.pdftoolkit.job.repository;

import com.iedev.pdftoolkit.job.entity.ConversionJobEntity;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.Optional;
import java.util.UUID;

public interface ConversionJobRepository extends JpaRepository<ConversionJobEntity, UUID> {

    @Query(value = """
            select *
            from conversion_jobs
            where (
                status = 'PENDING'
                and (next_attempt_at is null or next_attempt_at <= NOW())
            )
            or (
                status = 'PROCESSING'
                and (locked_until is null or locked_until <= NOW())
            )
            order by created_at, job_id
            limit 1
            for update skip locked""", nativeQuery = true)
    Optional<ConversionJobEntity> findNextPendingJobForUpdate();


    @Modifying
    @Query(value = """
        WITH failed_jobs AS (
            UPDATE conversion_jobs
            SET status = 'FAILED',
                error_message = 'Maximum processing attempts exceeded',
                completed_at = NOW(),
                updated_at = NOW(),
                locked_until = NULL,
                lock_token = NULL,
                next_attempt_at = NULL
            WHERE status = 'PROCESSING'
              AND attempt_count >= :maxAttempts
              AND (locked_until IS NULL OR locked_until <= NOW())
            RETURNING job_id, event_id, error_message, completed_at
        ),
        outbox_payloads AS MATERIALIZED (
            SELECT
                gen_random_uuid() AS outbox_event_id,
                job_id,
                event_id AS correlation_id,
                error_message,
                completed_at
            FROM failed_jobs
        )
        INSERT INTO outbox_events (
            event_id,
            job_id,
            payload,
            created_at
        )
        SELECT
            outbox_event_id,
            job_id,
            jsonb_build_object(
                'eventId', outbox_event_id,
                'correlationId', correlation_id,
                'status', 'FAILED',
                'files', '[]'::jsonb,
                'skippedFiles', '[]'::jsonb,
                'errorMessage', error_message,
                'completedAt', completed_at
            ),
            NOW()
        FROM outbox_payloads
        """, nativeQuery = true)
    int failExhaustedJobs(@Param("maxAttempts") int maxAttempts);

    @Modifying
    @Query(value = """
            UPDATE conversion_jobs
            SET locked_until = NOW() + (:leaseDurationMillis * INTERVAL '1 millisecond'),
                updated_at = NOW()
            WHERE job_id = :jobId
              AND status = 'PROCESSING'
              AND lock_token = :lockToken
              AND locked_until > NOW()
            """, nativeQuery = true)
    int renewLease(
            @Param("jobId") UUID jobId,
            @Param("lockToken") UUID lockToken,
            @Param("leaseDurationMillis") long leaseDurationMillis
    );

    @Query(value = """
            SELECT *
            FROM conversion_jobs
            WHERE job_id = :jobId
              AND lock_token = :lockToken
              AND status = 'PROCESSING'
              AND locked_until > NOW()
            FOR UPDATE
            """, nativeQuery = true)
    Optional<ConversionJobEntity> findActiveJobForUpdate(
            @Param("jobId") UUID jobId,
            @Param("lockToken") UUID lockToken
    );
}