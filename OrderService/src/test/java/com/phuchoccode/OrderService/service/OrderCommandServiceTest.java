package com.phuchoccode.OrderService.service;

import com.phuchoccode.CommonService.common.event.InventoryReservedEvent;
import com.phuchoccode.CommonService.common.event.PaymentProcessedEvent;
import com.phuchoccode.CommonService.common.event.ShipmentStartedEvent;
import com.phuchoccode.OrderService.application.service.OrderCommandService;
import com.phuchoccode.OrderService.domain.aggregate.OrderAggregate;
import com.phuchoccode.OrderService.domain.entity.OrderItem;
import com.phuchoccode.OrderService.domain.exception.IllegalStateTransitionException;
import com.phuchoccode.OrderService.domain.port.outbound.OrderEventPublisherPort;
import com.phuchoccode.OrderService.domain.port.outbound.OrderRepositoryPort;
import com.phuchoccode.OrderService.domain.valueobject.CustomerId;
import com.phuchoccode.OrderService.domain.valueobject.Money;
import com.phuchoccode.OrderService.domain.valueobject.OrderId;
import com.phuchoccode.OrderService.domain.valueobject.OrderStatus;
import com.phuchoccode.OrderService.domain.valueobject.ProductId;
import com.phuchoccode.OrderService.request.CreateOrderRequest;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
@DisplayName("OrderCommandService Unit Tests")
class OrderCommandServiceTest {

    @Mock
    private OrderRepositoryPort orderRepository;

    @Mock
    private OrderEventPublisherPort eventPublisher;

    // Registry thật (in-memory) để kiểm tra được giá trị counter
    private MeterRegistry meterRegistry;

    private OrderCommandService orderCommandService;

    private static final String ORDER_ID    = "order-001";
    private static final String CUSTOMER_ID = "cust-001";
    private static final String PRODUCT_ID  = "prod-001";

    @BeforeEach
    void setUp() {
        meterRegistry = new SimpleMeterRegistry();
        // Tạo thủ công thay vì @InjectMocks để chắc chắn đủ 3 dependency
        orderCommandService = new OrderCommandService(orderRepository, eventPublisher, meterRegistry);
    }

    // ─── createOrder ──────────────────────────────────────────

    @Nested
    @DisplayName("createOrder()")
    class CreateOrder {

        @Test
        @DisplayName("SUCCESS — lưu aggregate, publish event, tăng counter orders.created")
        void createOrder_success() {
            var request = new CreateOrderRequest(CUSTOMER_ID, PRODUCT_ID, 2, 100.0);

            OrderAggregate result = orderCommandService.createOrder(request);

            assertThat(result.status()).isEqualTo(OrderStatus.INVENTORY_RESERVING);
            assertThat(result.customerId().value()).isEqualTo(CUSTOMER_ID);
            assertThat(result.items()).hasSize(1);
            assertThat(result.items().get(0).productId().value()).isEqualTo(PRODUCT_ID);
            assertThat(result.items().get(0).quantity()).isEqualTo(2);

            verify(orderRepository).save(any(OrderAggregate.class));
            verify(eventPublisher).publish(anyList());
            assertThat(count("orders.created")).isEqualTo(1.0);
        }

        @Test
        @DisplayName("FAILURE — customerId null")
        void createOrder_nullCustomerId_throws() {
            var request = new CreateOrderRequest(null, PRODUCT_ID, 2, 100.0);
            assertThatThrownBy(() -> orderCommandService.createOrder(request))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("customerId required");
            verifyNoInteractions(orderRepository, eventPublisher);
            assertThat(count("orders.created")).isZero();
        }

        @Test
        @DisplayName("FAILURE — productId null")
        void createOrder_nullProductId_throws() {
            var request = new CreateOrderRequest(CUSTOMER_ID, null, 2, 100.0);
            assertThatThrownBy(() -> orderCommandService.createOrder(request))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("productId required");
        }

        @Test
        @DisplayName("FAILURE — quantity <= 0")
        void createOrder_zeroQuantity_throws() {
            var request = new CreateOrderRequest(CUSTOMER_ID, PRODUCT_ID, 0, 100.0);
            assertThatThrownBy(() -> orderCommandService.createOrder(request))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("quantity must > 0");
        }

        @Test
        @DisplayName("FAILURE — totalAmount <= 0")
        void createOrder_zeroAmount_throws() {
            var request = new CreateOrderRequest(CUSTOMER_ID, PRODUCT_ID, 2, 0.0);
            assertThatThrownBy(() -> orderCommandService.createOrder(request))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("amount must > 0");
        }

        @Test
        @DisplayName("FAILURE — nhiều lỗi được báo cùng lúc")
        void createOrder_multipleViolations_throws() {
            var request = new CreateOrderRequest(null, null, 0, 0.0);
            assertThatThrownBy(() -> orderCommandService.createOrder(request))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("customerId required")
                    .hasMessageContaining("productId required");
        }
    }

    // ─── Inventory ────────────────────────────────────────────

    @Nested
    @DisplayName("inventory events")
    class InventoryEvents {

        @Test
        @DisplayName("reserved=true → order sang PAYMENT_PROCESSING")
        void inventoryReserved_movesToPaymentProcessing() {
            var aggregate = aggregateIn(OrderStatus.INVENTORY_RESERVING);
            givenOrderExists(aggregate);

            orderCommandService.onInventoryReserved(InventoryReservedEvent.success(ORDER_ID, PRODUCT_ID, 2));

            assertThat(aggregate.status()).isEqualTo(OrderStatus.PAYMENT_PROCESSING);
            verify(orderRepository).save(aggregate);
            verify(eventPublisher).publish(anyList());
        }

        @Test
        @DisplayName("reserved=false (qua topic inventory.reserved) → CANCELLED")
        void inventoryReserved_false_cancelsOrder() {
            var aggregate = aggregateIn(OrderStatus.INVENTORY_RESERVING);
            givenOrderExists(aggregate);

            orderCommandService.onInventoryReserved(
                    InventoryReservedEvent.failure(ORDER_ID, PRODUCT_ID, 2, "Insufficient stock"));

            assertThat(aggregate.status()).isEqualTo(OrderStatus.CANCELLED);
            assertThat(count("saga.cancelled", "step", "INVENTORY")).isEqualTo(1.0);
        }

        @Test
        @DisplayName("topic inventory.failed → CANCELLED")
        void inventoryFailed_cancelsOrder() {
            var aggregate = aggregateIn(OrderStatus.INVENTORY_RESERVING);
            givenOrderExists(aggregate);

            orderCommandService.onInventoryFailed(
                    InventoryReservedEvent.failure(ORDER_ID, PRODUCT_ID, 2, "Insufficient stock"));

            assertThat(aggregate.status()).isEqualTo(OrderStatus.CANCELLED);
            verify(orderRepository).save(aggregate);
            verify(eventPublisher).publish(anyList());
            assertThat(count("saga.cancelled", "step", "INVENTORY")).isEqualTo(1.0);
        }
    }

    // ─── Payment ──────────────────────────────────────────────

    @Nested
    @DisplayName("payment events")
    class PaymentEvents {

        @Test
        @DisplayName("success → order sang SHIPMENT_PROCESSING")
        void paymentProcessed_movesToShipmentProcessing() {
            var aggregate = aggregateIn(OrderStatus.PAYMENT_PROCESSING);
            givenOrderExists(aggregate);

            orderCommandService.onPaymentProcessed(PaymentProcessedEvent.success("pay-001", ORDER_ID));

            assertThat(aggregate.status()).isEqualTo(OrderStatus.SHIPMENT_PROCESSING);
            verify(orderRepository).save(aggregate);
        }

        @Test
        @DisplayName("failure → CANCELLED")
        void paymentFailed_cancelsOrder() {
            var aggregate = aggregateIn(OrderStatus.PAYMENT_PROCESSING);
            givenOrderExists(aggregate);

            orderCommandService.onPaymentFailed(
                    PaymentProcessedEvent.failure("pay-001", ORDER_ID, "Insufficient balance"));

            assertThat(aggregate.status()).isEqualTo(OrderStatus.CANCELLED);
            verify(orderRepository).save(aggregate);
            verify(eventPublisher).publish(anyList());
            assertThat(count("saga.cancelled", "step", "PAYMENT")).isEqualTo(1.0);
        }
    }

    // ─── Shipment ─────────────────────────────────────────────

    @Nested
    @DisplayName("shipment events")
    class ShipmentEvents {

        @Test
        @DisplayName("success → COMPLETED, tăng counter saga.completed")
        void shipmentStarted_completesOrder() {
            var aggregate = aggregateIn(OrderStatus.SHIPMENT_PROCESSING);
            givenOrderExists(aggregate);

            orderCommandService.onShipmentStarted(ShipmentStartedEvent.success("ship-001", ORDER_ID));

            assertThat(aggregate.status()).isEqualTo(OrderStatus.COMPLETED);
            verify(orderRepository).save(aggregate);
            verify(eventPublisher).publish(anyList());
            assertThat(count("saga.completed")).isEqualTo(1.0);
        }

        @Test
        @DisplayName("failure → CANCELLED")
        void shipmentFailed_cancelsOrder() {
            var aggregate = aggregateIn(OrderStatus.SHIPMENT_PROCESSING);
            givenOrderExists(aggregate);

            orderCommandService.onShipmentFailed(
                    ShipmentStartedEvent.failure("ship-001", ORDER_ID, "No carrier available"));

            assertThat(aggregate.status()).isEqualTo(OrderStatus.CANCELLED);
            verify(orderRepository).save(aggregate);
            assertThat(count("saga.cancelled", "step", "SHIPMENT")).isEqualTo(1.0);
        }

        @Test
        @DisplayName("không tìm thấy order → không lưu, không publish")
        void shipmentStarted_orderNotFound_noSave() {
            when(orderRepository.findById(OrderId.of(ORDER_ID))).thenReturn(Optional.empty());

            orderCommandService.onShipmentStarted(ShipmentStartedEvent.success("ship-001", ORDER_ID));

            verify(orderRepository, never()).save(any());
            verifyNoInteractions(eventPublisher);
            assertThat(count("saga.completed")).isZero();
        }
    }

    // ─── Idempotency & event đến trễ ──────────────────────────

    @Nested
    @DisplayName("idempotency & late events")
    class IdempotencyAndLateEvents {

        @Test
        @DisplayName("hủy lần 2 khi đã CANCELLED → bỏ qua, không lưu, không publish")
        void cancel_alreadyCancelled_skips() {
            var aggregate = aggregateIn(OrderStatus.CANCELLED);
            givenOrderExists(aggregate);

            orderCommandService.onInventoryReserved(
                    InventoryReservedEvent.failure(ORDER_ID, PRODUCT_ID, 2, "Insufficient stock"));

            verify(orderRepository, never()).save(any());
            verifyNoInteractions(eventPublisher);
            assertThat(count("saga.cancelled", "step", "INVENTORY")).isZero();
        }

        @Test
        @DisplayName("shipment.started đến trễ khi order đã CANCELLED → không thành COMPLETED")
        void lateShipmentSuccess_onCancelledOrder_ignored() {
            var aggregate = aggregateIn(OrderStatus.CANCELLED);
            givenOrderExists(aggregate);

            orderCommandService.onShipmentStarted(ShipmentStartedEvent.success("ship-001", ORDER_ID));

            assertThat(aggregate.status()).isEqualTo(OrderStatus.CANCELLED);
            verify(orderRepository, never()).save(any());
            verifyNoInteractions(eventPublisher);
            assertThat(count("saga.completed")).isZero();
        }

        @Test
        @DisplayName("inventory.reserved trùng lặp khi order đã sang PAYMENT_PROCESSING → bỏ qua")
        void duplicateInventoryReserved_ignored() {
            var aggregate = aggregateIn(OrderStatus.PAYMENT_PROCESSING);
            givenOrderExists(aggregate);

            orderCommandService.onInventoryReserved(InventoryReservedEvent.success(ORDER_ID, PRODUCT_ID, 2));

            assertThat(aggregate.status()).isEqualTo(OrderStatus.PAYMENT_PROCESSING);
            verify(orderRepository, never()).save(any());
        }
    }

    // ─── Domain logic của OrderAggregate ──────────────────────

    @Nested
    @DisplayName("OrderAggregate domain logic")
    class AggregateDomainLogic {

        @Test
        @DisplayName("totalAmount = unitPrice × quantity")
        void totalAmount_calculatedCorrectly() {
            var aggregate = aggregateIn(OrderStatus.PENDING);
            // unitPrice = 50, quantity = 2
            assertThat(aggregate.totalAmount().amount().doubleValue()).isEqualTo(100.0);
        }

        @Test
        @DisplayName("không hủy được order đã COMPLETED")
        void cancel_completedOrder_throws() {
            var aggregate = aggregateIn(OrderStatus.COMPLETED);
            assertThatThrownBy(() -> aggregate.cancel("reason", "STEP"))
                    .isInstanceOf(IllegalStateTransitionException.class)
                    .hasMessageContaining("COMPLETED → CANCELLED");
        }

        @Test
        @DisplayName("không chuyển ngược trạng thái")
        void startInventoryReserving_wrongStatus_throws() {
            var aggregate = aggregateIn(OrderStatus.PAYMENT_PROCESSING);
            assertThatThrownBy(aggregate::startInventoryReserving)
                    .isInstanceOf(IllegalStateTransitionException.class);
        }

        @Test
        @DisplayName("pullDomainEvents xóa event sau khi lấy")
        void pullDomainEvents_clearsAfterPull() {
            var aggregate = OrderAggregate.create(
                    CustomerId.of(CUSTOMER_ID),
                    List.of(new OrderItem(ProductId.of(PRODUCT_ID), 2, Money.of(50.0))));

            assertThat(aggregate.pullDomainEvents()).isNotEmpty();
            assertThat(aggregate.pullDomainEvents()).isEmpty();
        }
    }

    // ─── Helpers ──────────────────────────────────────────────

    private void givenOrderExists(OrderAggregate aggregate) {
        when(orderRepository.findById(OrderId.of(ORDER_ID))).thenReturn(Optional.of(aggregate));
    }

    private OrderAggregate aggregateIn(OrderStatus status) {
        return OrderAggregate.restore(
                OrderId.of(ORDER_ID),
                CustomerId.of(CUSTOMER_ID),
                List.of(new OrderItem(ProductId.of(PRODUCT_ID), 2, Money.of(50.0))),
                status);
    }

    // Giá trị counter; 0 nếu counter chưa từng được tạo
    private double count(String name, String... tags) {
        var counter = meterRegistry.find(name).tags(tags).counter();
        return counter == null ? 0.0 : counter.count();
    }
}