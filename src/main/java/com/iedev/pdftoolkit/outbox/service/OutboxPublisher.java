package com.iedev.pdftoolkit.outbox.service;

import com.iedev.pdftoolkit.outbox.config.OutboxProperties;
import com.iedev.pdftoolkit.outbox.dto.ReservedOutboxBatch;
import com.iedev.pdftoolkit.outbox.entity.OutboxEventEntity;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Slf4j
@Component
@RequiredArgsConstructor
public class OutboxPublisher {

    @Value("${conversion.result-topic}")
    private String resultTopic;

    private final OutboxReservationService reservationService;
    private final OutboxProperties properties;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    public void publishBatch() {
        ReservedOutboxBatch batch = reservationService.reserveBatch(
                properties.getBatchSize(),
                properties.getReservationDuration()
        );

        if (batch.events().isEmpty()) {
            return;
        }

        for (OutboxEventEntity event : batch.events()) {
            publishEvent(event, batch.lockToken());
        }
    }

    private void publishEvent(OutboxEventEntity event, UUID lockToken) {
        try {
            kafkaTemplate.send(
                    resultTopic,
                    event.getEventId().toString(),
                    event.getPayload()
            ).get(
                    properties.getSendTimeout().toMillis(),
                    TimeUnit.MILLISECONDS
            );

            boolean published = reservationService.markAsPublished(
                    event.getEventId(),
                    lockToken
            );

            if (!published) {
                log.warn(
                        "Outbox event {} was sent to Kafka, but reservation ownership was lost",
                        event.getEventId()
                );
            }
        } catch (TimeoutException exception) {
            releaseReservationSafely(event, lockToken);

            log.error(
                    "Timed out while publishing outbox event {}",
                    event.getEventId(),
                    exception
            );
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();

            releaseReservationSafely(event, lockToken);

            log.warn(
                    "Publishing outbox event {} was interrupted",
                    event.getEventId(),
                    exception
            );
        } catch (Exception exception) {
            releaseReservationSafely(event, lockToken);

            log.error(
                    "Failed to publish outbox event {}",
                    event.getEventId(),
                    exception
            );
        }
    }

    private void releaseReservationSafely(OutboxEventEntity event, UUID lockToken) {
        try {
            reservationService.releaseReservation(event.getEventId(), lockToken);
        } catch (Exception exception) {
            log.error(
                    "Failed to release reservation for outbox event {}",
                    event.getEventId(),
                    exception
            );
        }
    }
}