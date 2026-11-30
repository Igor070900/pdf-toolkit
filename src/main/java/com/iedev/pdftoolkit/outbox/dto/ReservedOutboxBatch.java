package com.iedev.pdftoolkit.outbox.dto;

import com.iedev.pdftoolkit.outbox.entity.OutboxEventEntity;

import java.util.List;
import java.util.UUID;

public record ReservedOutboxBatch(
        UUID lockToken,
        List<OutboxEventEntity> events
) {
}