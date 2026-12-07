package com.phuchoccode.PaymentService.eventstore;

import com.phuchoccode.PaymentService.domain.event.*;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

@Component
@RequiredArgsConstructor
public class PaymentEventSerializer {

    private final ObjectMapper objectMapper;

    public String serialize(PaymentEvent event) {
        return objectMapper.writeValueAsString(event);
    }

    public PaymentEvent deserialize(String eventType, String payload) {
        return switch (eventType) {
            case "PaymentRequested" -> objectMapper.readValue(payload, PaymentRequested.class);
            case "PaymentCompleted" -> objectMapper.readValue(payload, PaymentCompleted.class);
            case "PaymentFailed"    -> objectMapper.readValue(payload, PaymentFailed.class);
            case "PaymentRefunded"  -> objectMapper.readValue(payload, PaymentRefunded.class);
            default -> throw new IllegalArgumentException("Unknown event type: " + eventType);
        };
    }
}