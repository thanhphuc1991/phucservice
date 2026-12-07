package com.phuchoccode.PaymentService.domain.event;

import java.time.Instant;

public record PaymentRequested(String paymentId, String orderId, Instant occurredAt)
        implements PaymentEvent {}