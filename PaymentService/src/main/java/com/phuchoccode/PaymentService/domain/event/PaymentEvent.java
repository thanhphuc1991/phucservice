package com.phuchoccode.PaymentService.domain.event;

import java.time.Instant;

public sealed interface PaymentEvent
        permits PaymentRequested, PaymentCompleted, PaymentFailed, PaymentRefunded {
    String paymentId();
    String orderId();
    Instant occurredAt();
}
