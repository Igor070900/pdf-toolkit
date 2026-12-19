package com.iedev.pdftoolkit.job.service;

import com.iedev.pdftoolkit.config.WorkerProperties;
import com.iedev.pdftoolkit.converter.ConversionResult;
import com.iedev.pdftoolkit.converter.ConvertedFileResult;
import com.iedev.pdftoolkit.job.entity.ConversionJobEntity;
import com.iedev.pdftoolkit.job.exception.LeaseLostException;
import com.iedev.pdftoolkit.job.repository.ConversionJobRepository;
import com.iedev.pdftoolkit.kafka.event.ConversionResultEvent;
import com.iedev.pdftoolkit.kafka.event.ConvertedFile;
import com.iedev.pdftoolkit.kafka.event.ConversionStatus;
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

/**
 * Сервис управления жизненным циклом задач конвертации.
 */
@Service
@RequiredArgsConstructor
public class JobService {

    private static final String CONVERSION_FAILED = "CONVERSION_FAILED";

    private final ConversionJobRepository conversionJobRepository;
    private final WorkerProperties workerProperties;
    private final OutboxEventRepository outboxEventRepository;

    /**
     * Получает следующую доступную задачу и резервирует её за worker.
     *
     * @param leaseDuration время действия lease
     * @return зарезервированная задача, если доступная задача найдена
     */
    @Transactional
    public Optional<ConversionJobEntity> claimNextJob(Duration leaseDuration) {
        conversionJobRepository.failExhaustedJobs(workerProperties.getMaxAttempts());

        return conversionJobRepository.findNextPendingJobForUpdate()
                .map(job -> {
                    job.markAsProcessing(leaseDuration, UUID.randomUUID());
                    return job;
                });
    }

    /**
     * Завершает задачу и сохраняет событие с результатом в Outbox.
     *
     * @param jobId идентификатор задачи
     * @param lockToken токен текущего lease
     * @param conversionResult результат конвертации
     */
    @Transactional
    public void completeJob(
            UUID jobId,
            UUID lockToken,
            ConversionResult conversionResult
    ) {
        ConversionJobEntity job = conversionJobRepository
                .findActiveJobForUpdate(jobId, lockToken)
                .orElseThrow(() -> new LeaseLostException(jobId));

        job.markAsCompleted();

        ConvertedFileResult result = conversionResult.result();

        ConvertedFile convertedFile = new ConvertedFile(
                result.bucket(),
                result.objectKey(),
                result.fileName()
        );

        ConversionResultEvent event = new ConversionResultEvent(
                UUID.randomUUID(),
                job.getEventId(),
                ConversionStatus.COMPLETED,
                convertedFile,
                conversionResult.skippedFiles(),
                null,
                job.getCompletedAt()
        );

        outboxEventRepository.save(
                new OutboxEventEntity(event.eventId(), job.getJobId(), event)
        );
    }

    /**
     * Завершает задачу с ошибкой и сохраняет событие в Outbox.
     *
     * @param jobId идентификатор задачи
     * @param lockToken токен текущего lease
     * @param errorMessage техническое описание ошибки
     */
    @Transactional
    public void failJob(UUID jobId, UUID lockToken, String errorMessage) {
        ConversionJobEntity job = conversionJobRepository
                .findActiveJobForUpdate(jobId, lockToken)
                .orElseThrow(() -> new LeaseLostException(jobId));

        job.markAsFailed(errorMessage);
        saveFailedResultEvent(job, errorMessage);
    }

    /**
     * Повторяет обработку задачи либо завершает её после исчерпания попыток.
     *
     * @param jobId идентификатор задачи
     * @param lockToken токен текущего lease
     * @param errorMessage техническое описание ошибки
     * @param maxAttempts максимальное количество попыток
     * @param initialDelay начальная задержка перед повтором
     * @param maxDelay максимальная задержка перед повтором
     */
    @Transactional
    public void retryOrFailJob(
            UUID jobId,
            UUID lockToken,
            String errorMessage,
            int maxAttempts,
            Duration initialDelay,
            Duration maxDelay
    ) {
        ConversionJobEntity job = conversionJobRepository
                .findActiveJobForUpdate(jobId, lockToken)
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

    /**
     * Продлевает lease задачи, если она всё ещё принадлежит текущему worker.
     *
     * @param jobId идентификатор задачи
     * @param lockToken токен текущего lease
     * @param leaseDuration новое время действия lease
     * @return true, если lease успешно продлён
     */
    @Transactional
    public boolean renewLease(UUID jobId, UUID lockToken, Duration leaseDuration) {
        int updated = conversionJobRepository.renewLease(
                jobId,
                lockToken,
                leaseDuration.toMillis()
        );

        return updated == 1;
    }

    private void saveFailedResultEvent(
            ConversionJobEntity job,
            String errorMessage
    ) {
        ConversionResultEvent event = new ConversionResultEvent(
                UUID.randomUUID(),
                job.getEventId(),
                ConversionStatus.FAILED,
                null,
                List.of(),
                new ConversionResultEvent.ErrorDetails(
                        CONVERSION_FAILED,
                        errorMessage
                ),
                job.getCompletedAt()
        );

        outboxEventRepository.save(
                new OutboxEventEntity(event.eventId(), job.getJobId(), event)
        );
    }
}