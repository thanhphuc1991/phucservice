package com.phuchoccode.PaymentService.eventstore;

import jakarta.persistence.*;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.time.Instant;

@Entity
@Table(name = "payment_event_store",
        uniqueConstraints = @UniqueConstraint(
                name = "uk_stream_version",
                columnNames = {"stream_id", "stream_version"}))
@Getter
@Setter
@NoArgsConstructor
public class StoredEvent {

    // Vị trí toàn cục: thứ tự replay khi dựng lại projection
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long position;

    @Column(name = "event_id", nullable = false, unique = true)
    private String eventId;

    @Column(name = "stream_id", nullable = false)
    private String streamId;

    @Column(name = "stream_version", nullable = false)
    private int version;

    @Column(name = "event_type", nullable = false)
    private String eventType;

    @Column(nullable = false, columnDefinition = "TEXT")
    private String payload;

    @Column(name = "occurred_at")
    private Instant occurredAt;
}