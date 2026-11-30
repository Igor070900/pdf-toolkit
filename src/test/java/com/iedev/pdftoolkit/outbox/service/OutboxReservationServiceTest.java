package com.iedev.pdftoolkit.outbox.service;

import com.iedev.pdftoolkit.outbox.dto.ReservedOutboxBatch;
import com.iedev.pdftoolkit.outbox.entity.OutboxEventEntity;
import com.iedev.pdftoolkit.outbox.repository.OutboxEventRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class OutboxReservationServiceTest {

    @Mock
    private OutboxEventRepository outboxEventRepository;

    @InjectMocks
    private OutboxReservationService service;

    @Test
    void shouldReturnEmptyBatchWhenNoEventsAvailable() {
        when(outboxEventRepository.findAvailableForReservation(50))
                .thenReturn(List.of());

        ReservedOutboxBatch result = service.reserveBatch(
                50,
                Duration.ofMinutes(1)
        );

        assertThat(result.events()).isEmpty();
        assertThat(result.lockToken()).isNull();
    }

    @Test
    void shouldReserveAllEventsWithSameLockToken() {
        OutboxEventEntity firstEvent = mock(OutboxEventEntity.class);
        OutboxEventEntity secondEvent = mock(OutboxEventEntity.class);

        when(outboxEventRepository.findAvailableForReservation(50))
                .thenReturn(List.of(firstEvent, secondEvent));

        ReservedOutboxBatch result = service.reserveBatch(
                50,
                Duration.ofMinutes(1)
        );

        assertThat(result.events())
                .containsExactly(firstEvent, secondEvent);
        assertThat(result.lockToken()).isNotNull();

        verify(firstEvent).reserve(eq(result.lockToken()), any());
        verify(secondEvent).reserve(eq(result.lockToken()), any());
    }

    @Test
    void shouldThrowExceptionWhenBatchSizeIsZero() {
        assertThatThrownBy(() ->
                service.reserveBatch(0, Duration.ofMinutes(1))
        ).isInstanceOf(IllegalArgumentException.class);

        verifyNoInteractions(outboxEventRepository);
    }

    @Test
    void shouldThrowExceptionWhenBatchSizeIsNegative() {
        assertThatThrownBy(() ->
                service.reserveBatch(-1, Duration.ofMinutes(1))
        ).isInstanceOf(IllegalArgumentException.class);

        verifyNoInteractions(outboxEventRepository);
    }

    @Test
    void shouldThrowExceptionWhenReservationDurationIsNull() {
        assertThatThrownBy(() ->
                service.reserveBatch(50, null)
        ).isInstanceOf(IllegalArgumentException.class);

        verifyNoInteractions(outboxEventRepository);
    }

    @Test
    void shouldThrowExceptionWhenReservationDurationIsZero() {
        assertThatThrownBy(() ->
                service.reserveBatch(50, Duration.ZERO)
        ).isInstanceOf(IllegalArgumentException.class);

        verifyNoInteractions(outboxEventRepository);
    }

    @Test
    void shouldThrowExceptionWhenReservationDurationIsNegative() {
        assertThatThrownBy(() ->
                service.reserveBatch(50, Duration.ofSeconds(-1))
        ).isInstanceOf(IllegalArgumentException.class);

        verifyNoInteractions(outboxEventRepository);
    }

    @Test
    void shouldMarkEventAsPublishedWhenReservationIsOwned() {
        UUID eventId = UUID.randomUUID();
        UUID lockToken = UUID.randomUUID();

        when(outboxEventRepository.markAsPublishedIfReserved(eventId, lockToken))
                .thenReturn(1);

        boolean result = service.markAsPublished(eventId, lockToken);

        assertThat(result).isTrue();

        verify(outboxEventRepository)
                .markAsPublishedIfReserved(eventId, lockToken);
    }

    @Test
    void shouldNotMarkEventAsPublishedWhenReservationIsNotOwned() {
        UUID eventId = UUID.randomUUID();
        UUID lockToken = UUID.randomUUID();

        when(outboxEventRepository.markAsPublishedIfReserved(eventId, lockToken))
                .thenReturn(0);

        boolean result = service.markAsPublished(eventId, lockToken);

        assertThat(result).isFalse();

        verify(outboxEventRepository)
                .markAsPublishedIfReserved(eventId, lockToken);
    }

    @Test
    void shouldReleaseReservationWhenReservationIsOwned() {
        UUID eventId = UUID.randomUUID();
        UUID lockToken = UUID.randomUUID();

        when(outboxEventRepository.releaseReservationIfOwned(eventId, lockToken))
                .thenReturn(1);

        boolean result = service.releaseReservation(eventId, lockToken);

        assertThat(result).isTrue();

        verify(outboxEventRepository)
                .releaseReservationIfOwned(eventId, lockToken);
    }

    @Test
    void shouldNotReleaseReservationWhenReservationIsNotOwned() {
        UUID eventId = UUID.randomUUID();
        UUID lockToken = UUID.randomUUID();

        when(outboxEventRepository.releaseReservationIfOwned(eventId, lockToken))
                .thenReturn(0);

        boolean result = service.releaseReservation(eventId, lockToken);

        assertThat(result).isFalse();

        verify(outboxEventRepository)
                .releaseReservationIfOwned(eventId, lockToken);
    }
}