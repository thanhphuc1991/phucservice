package com.phuchoccode.PaymentService.eventstore;

import com.phuchoccode.PaymentService.domain.event.PaymentEvent;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.UUID;

@Component
@RequiredArgsConstructor
public class EventStore {

    private final StoredEventRepository repository;
    private final PaymentEventSerializer serializer;

    public List<PaymentEvent> load(String streamId) {
        return repository.findByStreamIdOrderByVersionAsc(streamId).stream()
                .map(e -> serializer.deserialize(e.getEventType(), e.getPayload()))
                .toList();
    }

    // Toàn bộ event theo thứ tự ghi — dùng để dựng lại projection
    public List<PaymentEvent> loadAll() {
        return repository.findAllByOrderByPositionAsc().stream()
                .map(e -> serializer.deserialize(e.getEventType(), e.getPayload()))
                .toList();
    }

    // Phải chạy trong transaction của caller để event và projection cùng commit
    @Transactional(propagation = Propagation.MANDATORY)
    public void append(String streamId, int expectedVersion, List<PaymentEvent> events) {
        int version = expectedVersion;
        for (PaymentEvent event : events) {
            version++;
            var row = new StoredEvent();
            row.setEventId(UUID.randomUUID().toString());
            row.setStreamId(streamId);
            row.setVersion(version);
            row.setEventType(event.getClass().getSimpleName());
            row.setPayload(serializer.serialize(event));
            row.setOccurredAt(event.occurredAt());
            repository.save(row);
        }
        // Flush ngay để vi phạm unique (stream, version) nổ tại đây
        // (DataIntegrityViolationException = có ai đó vừa ghi cùng stream)
        repository.flush();
    }
}