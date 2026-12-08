package com.phuchoccode.InventoryService.service;

import com.phuchoccode.CommonService.common.event.*;
import com.phuchoccode.InventoryService.entity.Inventory;
import com.phuchoccode.InventoryService.entity.InventoryReservation;
import com.phuchoccode.InventoryService.model.ReservationStatus;
import com.phuchoccode.InventoryService.repository.InventoryRepository;
import com.phuchoccode.InventoryService.repository.InventoryReservationRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

@Service
@RequiredArgsConstructor
@Slf4j
public class InventoryCommandService {

    private final InventoryRepository inventoryRepository;
    private final InventoryReservationRepository reservationRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    // ─── Step 1: Lắng nghe OrderCreatedEvent ─────────────────

    @KafkaListener(topics = "order.created", groupId = "inventory-service-group")
    @Transactional
    public void onOrderCreated(OrderCreatedEvent event) {
        log.info("Reserving inventory — orderId={}, productId={}, qty={}",
                event.orderId(), event.productId(), event.quantity());

        // 1. Khóa dòng sản phẩm TRƯỚC. Message trùng đến đồng thời sẽ phải chờ ở đây,
        //    nên bước kiểm tra trùng bên dưới luôn thấy kết quả đã commit của message đầu.
        var inventory = inventoryRepository.findByIdForUpdate(event.productId()).orElse(null);

        // 2. Idempotency: order này đã có reservation thì đã xử lý rồi
        if (reservationRepository.existsByOrderId(event.orderId())) {
            log.warn("Duplicate order.created skipped — orderId={}", event.orderId());
            return;
        }

        if (inventory == null) {
            publishInventoryFailed(event, "Product not found");
            return;
        }
        if (inventory.getAvailableQuantity() < event.quantity()) {
            publishInventoryFailed(event, "Insufficient stock");
            return;
        }

        reserveStock(inventory, event);
    }

    private void reserveStock(Inventory inventory, OrderCreatedEvent event) {
        inventory.setAvailableQuantity(inventory.getAvailableQuantity() - event.quantity());
        inventory.setReservedQuantity(inventory.getReservedQuantity() + event.quantity());
        inventoryRepository.save(inventory);

        reservationRepository.save(
                InventoryReservation.reserve(event.orderId(), event.productId(), event.quantity()));

        sendAfterCommit("inventory.reserved", event.orderId(),
                InventoryReservedEvent.success(event.orderId(), event.productId(), event.quantity()));
        log.info("Inventory reserved — orderId={}", event.orderId());
    }

    private void publishInventoryFailed(OrderCreatedEvent event, String reason) {
        sendAfterCommit("inventory.failed", event.orderId(),
                InventoryReservedEvent.failure(
                        event.orderId(), event.productId(), event.quantity(), reason));
        log.warn("Inventory FAILED — orderId={}, reason={}", event.orderId(), reason);
    }

    // ─── Compensate ───────────────────────────────────────────

    @KafkaListener(topics = "payment.failed", groupId = "inventory-service-group")
    @Transactional
    public void onPaymentFailed(PaymentProcessedEvent event) {
        if (!event.success()) {
            releaseStock(event.orderId());
        }
    }

    @KafkaListener(topics = "shipment.failed", groupId = "inventory-service-group")
    @Transactional
    public void onShipmentFailed(ShipmentStartedEvent event) {
        if (!event.success()) {
            releaseStock(event.orderId());
        }
    }

    private void releaseStock(String orderId) {
        log.info("Compensating inventory — orderId={}", orderId);

        // Khóa dòng reservation: hai message release trùng nhau sẽ chạy tuần tự
        var reservation = reservationRepository.findByOrderIdForUpdate(orderId).orElse(null);
        if (reservation == null) {
            log.warn("No reservation to release — orderId={}", orderId);
            return;
        }
        if (reservation.getStatus() == ReservationStatus.RELEASED) {
            log.info("Reservation already released — orderId={}", orderId);
            return;
        }

        int quantity = reservation.getQuantity();
        var inventory = inventoryRepository.findByIdForUpdate(reservation.getProductId())
                .orElseThrow(() -> new IllegalStateException(
                        "Inventory row missing for productId=" + reservation.getProductId()));

        // Chỉ trả đúng phần của order này, không đụng tới phần của order khác
        inventory.setAvailableQuantity(inventory.getAvailableQuantity() + quantity);
        inventory.setReservedQuantity(inventory.getReservedQuantity() - quantity);
        inventoryRepository.save(inventory);

        reservation.release();
        reservationRepository.save(reservation);

        sendAfterCommit("inventory.released", orderId,
                InventoryReleasedEvent.of(orderId, reservation.getProductId(), quantity));
        log.info("Inventory released — orderId={}, quantity={}", orderId, quantity);
    }

    // ─── Gửi Kafka sau khi commit ─────────────────────────────

    // Có transaction: chỉ gửi nếu commit thành công (rollback thì không có event "ma").
    // Không có transaction (unit test): gửi ngay.
    private void sendAfterCommit(String topic, String key, Object payload) {
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    kafkaTemplate.send(topic, key, payload);
                }
            });
        } else {
            kafkaTemplate.send(topic, key, payload);
        }
    }
}