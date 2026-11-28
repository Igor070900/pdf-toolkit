package com.iedev.pdftoolkit.outbox.repository;

import com.iedev.pdftoolkit.outbox.entity.OutboxEventEntity;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;
import java.util.UUID;

public interface OutboxEventRepository extends JpaRepository<OutboxEventEntity, UUID> {

    @Query(value = """
        SELECT *
        FROM outbox_events
        WHERE published_at IS NULL
        ORDER BY created_at, event_id
        LIMIT :batchSize
        FOR UPDATE SKIP LOCKED
        """, nativeQuery = true)
    List<OutboxEventEntity> findUnpublishedForUpdate(@Param("batchSize") int batchSize);
}