package com.phuchoccode.PaymentService.domain.event;

import java.time.Instant;

public record PaymentFailed(String paymentId, String orderId, String reason, Instant occurredAt)
        implements PaymentEvent {}