package com.iedev.pdftoolkit.outbox.service;

import com.iedev.pdftoolkit.outbox.dto.ReservedOutboxBatch;
import com.iedev.pdftoolkit.outbox.entity.OutboxEventEntity;
import com.iedev.pdftoolkit.outbox.repository.OutboxEventRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class OutboxReservationService {

    private final OutboxEventRepository outboxEventRepository;

    @Transactional
    public ReservedOutboxBatch reserveBatch(
            int batchSize,
            Duration reservationDuration
    ) {
        if (batchSize <= 0) {
            throw new IllegalArgumentException("Batch size must be positive");
        }

        if (reservationDuration == null || reservationDuration.isNegative()
            || reservationDuration.isZero()) {
            throw new IllegalArgumentException(
                    "Reservation duration must be positive"
            );
        }

        List<OutboxEventEntity> events =
                outboxEventRepository.findAvailableForReservation(batchSize);

        if (events.isEmpty()) {
            return new ReservedOutboxBatch(null, List.of());
        }

        UUID lockToken = UUID.randomUUID();
        OffsetDateTime lockedUntil = OffsetDateTime.now().plus(reservationDuration);

        events.forEach(event -> event.reserve(lockToken, lockedUntil));

        return new ReservedOutboxBatch(lockToken, events);
    }

    @Transactional
    public boolean markAsPublished(UUID eventId, UUID lockToken) {
        return outboxEventRepository.markAsPublishedIfReserved(eventId, lockToken) == 1;
    }

    @Transactional
    public boolean releaseReservation(UUID eventId, UUID lockToken) {
        return outboxEventRepository.releaseReservationIfOwned(eventId, lockToken) == 1;
    }
}