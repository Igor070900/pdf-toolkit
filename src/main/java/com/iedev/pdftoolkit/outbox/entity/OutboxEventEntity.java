package com.iedev.pdftoolkit.outbox.entity;

import com.iedev.pdftoolkit.kafka.event.ConversionResultEvent;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.PrePersist;
import jakarta.persistence.Table;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import java.time.OffsetDateTime;
import java.util.Objects;
import java.util.UUID;

@Entity
@NoArgsConstructor(access = AccessLevel.PROTECTED)
@Table(name = "outbox_events")
@Getter
public class OutboxEventEntity {

    @Id
    @Column(name = "event_id", nullable = false)
    private UUID eventId;

    @Column(name = "job_id", nullable = false)
    private UUID jobId;

    @Column(name = "payload", nullable = false, columnDefinition = "jsonb")
    @JdbcTypeCode(SqlTypes.JSON)
    private ConversionResultEvent payload;

    @Column(name = "created_at", nullable = false)
    private OffsetDateTime createdAt;

    @Column(name = "published_at")
    private OffsetDateTime publishedAt;

    @Column(name = "locked_until")
    private OffsetDateTime lockedUntil;

    @Column(name = "lock_token")
    private UUID lockToken;

    public OutboxEventEntity(UUID eventId, UUID jobId, ConversionResultEvent payload) {
        this.eventId = eventId;
        this.jobId = jobId;
        this.payload = payload;
    }

    @PrePersist
    protected void onCreate() {
        createdAt = OffsetDateTime.now();
    }

    public void reserve(UUID lockToken, OffsetDateTime lockedUntil) {
        if (publishedAt != null) {
            throw new IllegalStateException("Published event cannot be reserved");
        }

        this.lockToken = Objects.requireNonNull(lockToken);
        this.lockedUntil = Objects.requireNonNull(lockedUntil);
    }

}