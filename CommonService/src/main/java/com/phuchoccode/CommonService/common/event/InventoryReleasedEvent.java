package com.phuchoccode.CommonService.common.event;

import java.util.UUID;

public record InventoryReleasedEvent(
        String eventId,
        String orderId,
        String productId,
        int quantity
) implements SagaEvent {

    public static InventoryReleasedEvent of(String orderId, String productId, int quantity) {
        return new InventoryReleasedEvent(UUID.randomUUID().toString(), orderId, productId, quantity);
    }
}