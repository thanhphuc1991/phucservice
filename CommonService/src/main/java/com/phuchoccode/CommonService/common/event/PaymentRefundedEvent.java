package com.phuchoccode.CommonService.common.event;

import java.util.UUID;

public record PaymentRefundedEvent(
        String eventId,
        String orderId,
        String paymentId
) implements SagaEvent {

    public static PaymentRefundedEvent of(String orderId, String paymentId) {
        return new PaymentRefundedEvent(UUID.randomUUID().toString(), orderId, paymentId);
    }
}