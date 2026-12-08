package com.phuchoccode.InventoryService.service;

import com.phuchoccode.CommonService.common.event.*;
import com.phuchoccode.InventoryService.entity.Inventory;
import com.phuchoccode.InventoryService.entity.InventoryReservation;
import com.phuchoccode.InventoryService.model.ReservationStatus;
import com.phuchoccode.InventoryService.repository.InventoryRepository;
import com.phuchoccode.InventoryService.repository.InventoryReservationRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
@DisplayName("InventoryCommandService Unit Tests")
class InventoryCommandServiceTest {

    @Mock private InventoryRepository inventoryRepository;
    @Mock private InventoryReservationRepository reservationRepository;
    @Mock private KafkaTemplate<String, Object> kafkaTemplate;

    private InventoryCommandService service;

    private static final String ORDER_ID   = "order-001";
    private static final String PRODUCT_ID = "prod-001";

    @BeforeEach
    void setUp() {
        // Tạo thủ công để chắc chắn đủ 3 dependency
        service = new InventoryCommandService(inventoryRepository, reservationRepository, kafkaTemplate);
    }

    // ─── onOrderCreated ───────────────────────────────────────

    @Nested
    @DisplayName("onOrderCreated()")
    class OnOrderCreated {

        @Test
        @DisplayName("Đủ hàng → trừ kho, tạo reservation, gửi inventory.reserved(true)")
        void sufficientStock_reserves() {
            var inv = inventory(10, 0);
            when(inventoryRepository.findByIdForUpdate(PRODUCT_ID)).thenReturn(Optional.of(inv));

            service.onOrderCreated(orderCreated(ORDER_ID, 3));

            assertThat(inv.getAvailableQuantity()).isEqualTo(7);
            assertThat(inv.getReservedQuantity()).isEqualTo(3);
            verify(inventoryRepository).save(inv);

            var reservationCaptor = ArgumentCaptor.forClass(InventoryReservation.class);
            verify(reservationRepository).save(reservationCaptor.capture());
            var reservation = reservationCaptor.getValue();
            assertThat(reservation.getOrderId()).isEqualTo(ORDER_ID);
            assertThat(reservation.getProductId()).isEqualTo(PRODUCT_ID);
            assertThat(reservation.getQuantity()).isEqualTo(3);
            assertThat(reservation.getStatus()).isEqualTo(ReservationStatus.RESERVED);

            var eventCaptor = ArgumentCaptor.forClass(InventoryReservedEvent.class);
            verify(kafkaTemplate).send(eq("inventory.reserved"), eq(ORDER_ID), eventCaptor.capture());
            assertThat(eventCaptor.getValue().reserved()).isTrue();
            assertThat(eventCaptor.getValue().quantity()).isEqualTo(3);
        }

        @Test
        @DisplayName("Không đủ hàng (có 2, cần 3) → không đổi kho, gửi inventory.failed")
        void insufficientStock_publishesFailed() {
            var inv = inventory(2, 0);
            when(inventoryRepository.findByIdForUpdate(PRODUCT_ID)).thenReturn(Optional.of(inv));

            service.onOrderCreated(orderCreated(ORDER_ID, 3));

            assertThat(inv.getAvailableQuantity()).isEqualTo(2);
            assertThat(inv.getReservedQuantity()).isZero();
            verify(inventoryRepository, never()).save(any());
            verify(reservationRepository, never()).save(any());

            var eventCaptor = ArgumentCaptor.forClass(InventoryReservedEvent.class);
            verify(kafkaTemplate).send(eq("inventory.failed"), eq(ORDER_ID), eventCaptor.capture());
            assertThat(eventCaptor.getValue().reserved()).isFalse();
            assertThat(eventCaptor.getValue().failureReason()).isEqualTo("Insufficient stock");
            verify(kafkaTemplate, never()).send(eq("inventory.reserved"), anyString(), any());
        }

        @Test
        @DisplayName("Không có sản phẩm → gửi inventory.failed")
        void productNotFound_publishesFailed() {
            when(inventoryRepository.findByIdForUpdate(PRODUCT_ID)).thenReturn(Optional.empty());

            service.onOrderCreated(orderCreated(ORDER_ID, 3));

            verify(inventoryRepository, never()).save(any());
            verify(reservationRepository, never()).save(any());

            var eventCaptor = ArgumentCaptor.forClass(InventoryReservedEvent.class);
            verify(kafkaTemplate).send(eq("inventory.failed"), eq(ORDER_ID), eventCaptor.capture());
            assertThat(eventCaptor.getValue().failureReason()).isEqualTo("Product not found");
        }

        @Test
        @DisplayName("Biên: có đúng bằng số cần (3/3) → vẫn reserve được")
        void exactStock_succeeds() {
            var inv = inventory(3, 0);
            when(inventoryRepository.findByIdForUpdate(PRODUCT_ID)).thenReturn(Optional.of(inv));

            service.onOrderCreated(orderCreated(ORDER_ID, 3));

            assertThat(inv.getAvailableQuantity()).isZero();
            assertThat(inv.getReservedQuantity()).isEqualTo(3);
            verify(kafkaTemplate).send(eq("inventory.reserved"), eq(ORDER_ID), any(InventoryReservedEvent.class));
        }

        @Test
        @DisplayName("Idempotency: order.created trùng (đã có reservation) → bỏ qua hoàn toàn")
        void duplicateEvent_skipped() {
            var inv = inventory(10, 0);
            when(inventoryRepository.findByIdForUpdate(PRODUCT_ID)).thenReturn(Optional.of(inv));
            when(reservationRepository.existsByOrderId(ORDER_ID)).thenReturn(true);

            service.onOrderCreated(orderCreated(ORDER_ID, 3));

            assertThat(inv.getAvailableQuantity()).isEqualTo(10);   // không bị trừ lần 2
            assertThat(inv.getReservedQuantity()).isZero();
            verify(inventoryRepository, never()).save(any());
            verify(reservationRepository, never()).save(any());
            verifyNoInteractions(kafkaTemplate);
        }

        @Test
        @DisplayName("Hai order cùng sản phẩm → mỗi order có reservation riêng, không ghi đè nhau")
        void twoOrdersSameProduct_haveSeparateReservations() {
            var inv = inventory(10, 0);
            when(inventoryRepository.findByIdForUpdate(PRODUCT_ID)).thenReturn(Optional.of(inv));

            service.onOrderCreated(orderCreated("order-A", 2));
            service.onOrderCreated(orderCreated("order-B", 3));

            assertThat(inv.getAvailableQuantity()).isEqualTo(5);
            assertThat(inv.getReservedQuantity()).isEqualTo(5);

            var captor = ArgumentCaptor.forClass(InventoryReservation.class);
            verify(reservationRepository, times(2)).save(captor.capture());
            assertThat(captor.getAllValues())
                    .extracting(InventoryReservation::getOrderId)
                    .containsExactly("order-A", "order-B");
        }
    }

    // ─── Compensation ─────────────────────────────────────────

    @Nested
    @DisplayName("Compensation — trả kho khi payment/shipment thất bại")
    class Compensation {

        @Test
        @DisplayName("payment.failed → chỉ trả phần của order này (2), không đụng phần order khác")
        void paymentFailed_releasesOnlyThisOrdersQuantity() {
            // Kho đang giữ 5: 2 của order này + 3 của order khác
            var inv = inventory(5, 5);
            var reservation = InventoryReservation.reserve(ORDER_ID, PRODUCT_ID, 2);
            when(reservationRepository.findByOrderIdForUpdate(ORDER_ID)).thenReturn(Optional.of(reservation));
            when(inventoryRepository.findByIdForUpdate(PRODUCT_ID)).thenReturn(Optional.of(inv));

            service.onPaymentFailed(PaymentProcessedEvent.failure("pay-001", ORDER_ID, "Insufficient balance"));

            assertThat(inv.getAvailableQuantity()).isEqualTo(7);
            assertThat(inv.getReservedQuantity()).isEqualTo(3);     // phần order khác còn nguyên
            assertThat(reservation.getStatus()).isEqualTo(ReservationStatus.RELEASED);
            verify(inventoryRepository).save(inv);
            verify(reservationRepository).save(reservation);

            var captor = ArgumentCaptor.forClass(InventoryReleasedEvent.class);
            verify(kafkaTemplate).send(eq("inventory.released"), eq(ORDER_ID), captor.capture());
            assertThat(captor.getValue().quantity()).isEqualTo(2);
            assertThat(captor.getValue().productId()).isEqualTo(PRODUCT_ID);
        }

        @Test
        @DisplayName("shipment.failed → trả kho và gửi inventory.released")
        void shipmentFailed_releasesStock() {
            var inv = inventory(2, 5);
            var reservation = InventoryReservation.reserve(ORDER_ID, PRODUCT_ID, 5);
            when(reservationRepository.findByOrderIdForUpdate(ORDER_ID)).thenReturn(Optional.of(reservation));
            when(inventoryRepository.findByIdForUpdate(PRODUCT_ID)).thenReturn(Optional.of(inv));

            service.onShipmentFailed(ShipmentStartedEvent.failure("ship-001", ORDER_ID, "No carrier"));

            assertThat(inv.getAvailableQuantity()).isEqualTo(7);
            assertThat(inv.getReservedQuantity()).isZero();
            verify(kafkaTemplate).send(eq("inventory.released"), eq(ORDER_ID), any(InventoryReleasedEvent.class));
        }

        @Test
        @DisplayName("Idempotency: reservation đã RELEASED → không trả kho lần 2")
        void alreadyReleased_skipped() {
            var reservation = InventoryReservation.reserve(ORDER_ID, PRODUCT_ID, 2);
            reservation.release();
            when(reservationRepository.findByOrderIdForUpdate(ORDER_ID)).thenReturn(Optional.of(reservation));

            service.onPaymentFailed(PaymentProcessedEvent.failure("pay-001", ORDER_ID, "x"));

            verifyNoInteractions(inventoryRepository, kafkaTemplate);
            verify(reservationRepository, never()).save(any());
        }

        @Test
        @DisplayName("Không có reservation → không làm gì")
        void noReservation_noAction() {
            when(reservationRepository.findByOrderIdForUpdate(ORDER_ID)).thenReturn(Optional.empty());

            service.onShipmentFailed(ShipmentStartedEvent.failure("ship-001", ORDER_ID, "x"));

            verifyNoInteractions(inventoryRepository, kafkaTemplate);
        }

        @Test
        @DisplayName("Event payment thành công lọt vào topic failed → bỏ qua")
        void paymentSuccessEvent_ignored() {
            service.onPaymentFailed(PaymentProcessedEvent.success("pay-001", ORDER_ID));

            verifyNoInteractions(inventoryRepository, reservationRepository, kafkaTemplate);
        }

        @Test
        @DisplayName("Event shipment thành công lọt vào topic failed → bỏ qua")
        void shipmentSuccessEvent_ignored() {
            service.onShipmentFailed(ShipmentStartedEvent.success("ship-001", ORDER_ID));

            verifyNoInteractions(inventoryRepository, reservationRepository, kafkaTemplate);
        }
    }

    // ─── Helpers ──────────────────────────────────────────────

    private OrderCreatedEvent orderCreated(String orderId, int quantity) {
        return new OrderCreatedEvent("evt-" + orderId, orderId, "cust-001", PRODUCT_ID, quantity, quantity * 50.0);
    }

    private Inventory inventory(int available, int reserved) {
        var inv = new Inventory();
        inv.setProductId(PRODUCT_ID);
        inv.setAvailableQuantity(available);
        inv.setReservedQuantity(reserved);
        return inv;
    }
}