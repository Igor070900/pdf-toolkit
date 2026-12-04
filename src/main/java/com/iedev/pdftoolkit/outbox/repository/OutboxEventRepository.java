package com.iedev.pdftoolkit.outbox.repository;

import com.iedev.pdftoolkit.outbox.entity.OutboxEventEntity;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;
import java.util.UUID;

public interface OutboxEventRepository extends JpaRepository<OutboxEventEntity, UUID> {

    @Query(value = """
    SELECT *
    FROM outbox_events
    WHERE published_at IS NULL
      AND (locked_until IS NULL OR locked_until <= CURRENT_TIMESTAMP)
    ORDER BY created_at, event_id
    LIMIT :batchSize
    FOR UPDATE SKIP LOCKED
    """, nativeQuery = true)
    List<OutboxEventEntity> findAvailableForReservation(
            @Param("batchSize") int batchSize
    );

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query(value = """
    UPDATE outbox_events
    SET published_at = CURRENT_TIMESTAMP,
        lock_token = NULL,
        locked_until = NULL
    WHERE event_id = :eventId
      AND lock_token = :lockToken
      AND published_at IS NULL
    """, nativeQuery = true)
    int markAsPublishedIfReserved(
            @Param("eventId") UUID eventId,
            @Param("lockToken") UUID lockToken
    );

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query(value = """
    UPDATE outbox_events
    SET lock_token = NULL,
        locked_until = NULL
    WHERE event_id = :eventId
      AND lock_token = :lockToken
      AND published_at IS NULL
    """, nativeQuery = true)
    int releaseReservationIfOwned(
            @Param("eventId") UUID eventId,
            @Param("lockToken") UUID lockToken
    );
}