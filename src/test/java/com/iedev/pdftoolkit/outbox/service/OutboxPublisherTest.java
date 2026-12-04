package com.iedev.pdftoolkit.outbox.service;

import com.iedev.pdftoolkit.outbox.config.OutboxProperties;
import com.iedev.pdftoolkit.outbox.dto.ReservedOutboxBatch;
import com.iedev.pdftoolkit.outbox.entity.OutboxEventEntity;
import com.iedev.pdftoolkit.kafka.event.ConversionResultEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class OutboxPublisherTest {

    private static final String RESULT_TOPIC = "pdf-conversion-results";

    @Mock
    private OutboxReservationService reservationService;

    @Mock
    private OutboxProperties properties;

    @Mock
    private KafkaTemplate<String, Object> kafkaTemplate;

    private OutboxPublisher publisher;

    @BeforeEach
    void setUp() {
        publisher = new OutboxPublisher(
                reservationService,
                properties,
                kafkaTemplate
        );

        when(properties.getBatchSize()).thenReturn(50);
        when(properties.getReservationDuration())
                .thenReturn(java.time.Duration.ofMinutes(1));
    }

    @Test
    void shouldDoNothingWhenReservedBatchIsEmpty() {
        when(reservationService.reserveBatch(
                50,
                java.time.Duration.ofMinutes(1)
        )).thenReturn(new ReservedOutboxBatch(null, List.of()));

        publisher.publishBatch();

        verifyNoInteractions(kafkaTemplate);
        verify(reservationService, never()).markAsPublished(any(), any());
        verify(reservationService, never()).releaseReservation(any(), any());
    }

    @Test
    void shouldPublishEventAndMarkItAsPublished() {
        UUID eventId = UUID.randomUUID();
        UUID lockToken = UUID.randomUUID();
        ConversionResultEvent payload = mock(ConversionResultEvent.class);
        OutboxEventEntity event = new OutboxEventEntity(
                eventId,
                UUID.randomUUID(),
                payload
        );

        when(reservationService.reserveBatch(
                50,
                java.time.Duration.ofMinutes(1)
        )).thenReturn(new ReservedOutboxBatch(lockToken, List.of(event)));

        when(kafkaTemplate.send(
                RESULT_TOPIC,
                eventId.toString(),
                payload
        )).thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));

        when(reservationService.markAsPublished(eventId, lockToken))
                .thenReturn(true);

        publisher.publishBatch();

        verify(kafkaTemplate).send(
                RESULT_TOPIC,
                eventId.toString(),
                payload
        );
        verify(reservationService).markAsPublished(eventId, lockToken);
        verify(reservationService, never())
                .releaseReservation(any(), any());
    }

    @Test
    void shouldReleaseReservationWhenKafkaSendFails() {
        UUID eventId = UUID.randomUUID();
        UUID lockToken = UUID.randomUUID();
        ConversionResultEvent payload = mock(ConversionResultEvent.class);
        OutboxEventEntity event = new OutboxEventEntity(
                eventId,
                UUID.randomUUID(),
                payload
        );

        when(reservationService.reserveBatch(
                50,
                java.time.Duration.ofMinutes(1)
        )).thenReturn(new ReservedOutboxBatch(lockToken, List.of(event)));

        CompletableFuture<SendResult<String, Object>> failedFuture =
                new CompletableFuture<>();
        failedFuture.completeExceptionally(
                new RuntimeException("Kafka is unavailable")
        );

        when(kafkaTemplate.send(
                RESULT_TOPIC,
                eventId.toString(),
                payload
        )).thenReturn(failedFuture);

        publisher.publishBatch();

        verify(reservationService).releaseReservation(eventId, lockToken);
        verify(reservationService, never())
                .markAsPublished(any(), any());
    }

    @Test
    void shouldReleaseReservationWhenKafkaSendTimesOut() {
        UUID eventId = UUID.randomUUID();
        UUID lockToken = UUID.randomUUID();
        ConversionResultEvent payload = mock(ConversionResultEvent.class);

        OutboxEventEntity event = new OutboxEventEntity(
                eventId,
                UUID.randomUUID(),
                payload
        );

        when(reservationService.reserveBatch(
                50,
                java.time.Duration.ofMinutes(1)
        )).thenReturn(new ReservedOutboxBatch(lockToken, List.of(event)));

        when(properties.getSendTimeout())
                .thenReturn(java.time.Duration.ofMillis(50));

        when(properties.getSendTimeout())
                .thenReturn(java.time.Duration.ofMillis(50));

        CompletableFuture<SendResult<String, Object>> pendingFuture =
                new CompletableFuture<>();

        when(kafkaTemplate.send(
                RESULT_TOPIC,
                eventId.toString(),
                payload
        )).thenReturn(pendingFuture);

        publisher.publishBatch();

        verify(reservationService).releaseReservation(eventId, lockToken);
        verify(reservationService, never())
                .markAsPublished(any(), any());
    }

    @Test
    void shouldNotMarkEventAsPublishedWhenReservationOwnershipIsLost() {
        UUID eventId = UUID.randomUUID();
        UUID lockToken = UUID.randomUUID();
        ConversionResultEvent payload = mock(ConversionResultEvent.class);
        OutboxEventEntity event = new OutboxEventEntity(
                eventId,
                UUID.randomUUID(),
                payload
        );

        when(reservationService.reserveBatch(
                50,
                java.time.Duration.ofMinutes(1)
        )).thenReturn(new ReservedOutboxBatch(lockToken, List.of(event)));

        when(kafkaTemplate.send(
                RESULT_TOPIC,
                eventId.toString(),
                payload
        )).thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));

        when(reservationService.markAsPublished(eventId, lockToken))
                .thenReturn(false);

        publisher.publishBatch();

        verify(kafkaTemplate).send(
                RESULT_TOPIC,
                eventId.toString(),
                payload
        );
        verify(reservationService).markAsPublished(eventId, lockToken);
        verify(reservationService, never())
                .releaseReservation(any(), any());
    }

    @Test
    void shouldRestoreInterruptFlagAndReleaseReservationWhenPublishingIsInterrupted()
            throws InterruptedException {

        UUID eventId = UUID.randomUUID();
        UUID lockToken = UUID.randomUUID();
        ConversionResultEvent payload = mock(ConversionResultEvent.class);

        OutboxEventEntity event = new OutboxEventEntity(
                eventId,
                UUID.randomUUID(),
                payload
        );

        CompletableFuture<SendResult<String, Object>> pendingFuture =
                new CompletableFuture<>();

        CountDownLatch sendStarted = new CountDownLatch(1);
        AtomicBoolean interruptRestored = new AtomicBoolean(false);

        when(reservationService.reserveBatch(
                50,
                java.time.Duration.ofMinutes(1)
        )).thenReturn(new ReservedOutboxBatch(lockToken, List.of(event)));

        when(kafkaTemplate.send(
                RESULT_TOPIC,
                eventId.toString(),
                payload
        )).thenAnswer(invocation -> {
            sendStarted.countDown();
            return pendingFuture;
        });

        when(properties.getSendTimeout())
                .thenReturn(java.time.Duration.ofSeconds(10));

        Thread publishingThread = new Thread(() -> {
            publisher.publishBatch();
            interruptRestored.set(Thread.currentThread().isInterrupted());
        });

        publishingThread.start();

        assertThat(sendStarted.await(5, TimeUnit.SECONDS)).isTrue();

        publishingThread.interrupt();
        publishingThread.join(5000);

        assertThat(publishingThread.isAlive()).isFalse();
        assertThat(interruptRestored.get()).isTrue();

        verify(reservationService).releaseReservation(eventId, lockToken);
        verify(reservationService, never()).markAsPublished(any(), any());
    }
}