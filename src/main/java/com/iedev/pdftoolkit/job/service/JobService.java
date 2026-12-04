package com.iedev.pdftoolkit.job.service;

import com.iedev.pdftoolkit.config.WorkerProperties;
import com.iedev.pdftoolkit.converter.ConversionResult;
import com.iedev.pdftoolkit.job.entity.ConversionJobEntity;
import com.iedev.pdftoolkit.job.exception.LeaseLostException;
import com.iedev.pdftoolkit.job.repository.ConversionJobRepository;
import com.iedev.pdftoolkit.kafka.event.ConversionResultEvent;
import com.iedev.pdftoolkit.kafka.event.ConversionStatus;
import com.iedev.pdftoolkit.kafka.event.ConvertedFile;
import com.iedev.pdftoolkit.outbox.entity.OutboxEventEntity;
import com.iedev.pdftoolkit.outbox.repository.OutboxEventRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class JobService {

    private final ConversionJobRepository conversionJobRepository;
    private final WorkerProperties workerProperties;
    private final OutboxEventRepository outboxEventRepository;

    @Transactional
    public Optional<ConversionJobEntity> claimNextJob(Duration leaseDuration) {
        conversionJobRepository.failExhaustedJobs(workerProperties.getMaxAttempts());
        return conversionJobRepository.findNextPendingJobForUpdate()
                .map(job -> {
                    job.markAsProcessing(leaseDuration, UUID.randomUUID());
                    return job;
                });
    }

    @Transactional
    public void completeJob(UUID jobId, UUID lockToken, ConversionResult conversionResult) {
        ConversionJobEntity job = conversionJobRepository.findActiveJobForUpdate(jobId, lockToken)
                .orElseThrow(() -> new LeaseLostException(jobId));

        job.markAsCompleted();

        List<ConvertedFile> files = conversionResult.files().stream()
                .map(file -> new ConvertedFile(
                        file.bucket(),
                        file.objectKey(),
                        file.fileName()
                ))
                .toList();

        ConversionResultEvent event = new ConversionResultEvent(
                UUID.randomUUID(),
                job.getEventId(),
                ConversionStatus.COMPLETED,
                files,
                conversionResult.skippedFiles(),
                null,
                job.getCompletedAt()
        );

        outboxEventRepository.save(
                new OutboxEventEntity(event.eventId(), job.getJobId(), event)
        );
    }

    @Transactional
    public void failJob(UUID jobId, UUID lockToken, String errorMessage) {
        ConversionJobEntity job = conversionJobRepository.findActiveJobForUpdate(jobId, lockToken)
                .orElseThrow(() -> new LeaseLostException(jobId));

        job.markAsFailed(errorMessage);
        saveFailedResultEvent(job, errorMessage);
    }

    @Transactional
    public void retryOrFailJob(
            UUID jobId,
            UUID lockToken,
            String errorMessage,
            int maxAttempts,
            Duration initialDelay,
            Duration maxDelay
    ) {
        ConversionJobEntity job = conversionJobRepository.findActiveJobForUpdate(jobId, lockToken)
                .orElseThrow(() -> new LeaseLostException(jobId));

        if (job.getAttemptCount() >= maxAttempts) {
            job.markAsFailed(errorMessage);
            saveFailedResultEvent(job, errorMessage);
            return;
        }

        long multiplier = 1L << (job.getAttemptCount() - 1);
        Duration retryDelay = initialDelay.multipliedBy(multiplier);
        if (retryDelay.compareTo(maxDelay) > 0) {
            retryDelay = maxDelay;
        }

        job.markAsRetry(errorMessage, OffsetDateTime.now().plus(retryDelay));
    }

    @Transactional
    public boolean renewLease(UUID jobId, UUID lockToken, Duration leaseDuration) {
        int updated = conversionJobRepository.renewLease(
                jobId,
                lockToken,
                leaseDuration.toMillis()
        );
        return updated == 1;
    }

    private void saveFailedResultEvent(ConversionJobEntity job, String errorMessage) {
        ConversionResultEvent event = new ConversionResultEvent(
                UUID.randomUUID(),
                job.getEventId(),
                ConversionStatus.FAILED,
                List.of(),
                List.of(),
                errorMessage,
                job.getCompletedAt()
        );

        outboxEventRepository.save(
                new OutboxEventEntity(event.eventId(), job.getJobId(), event)
        );
    }
}