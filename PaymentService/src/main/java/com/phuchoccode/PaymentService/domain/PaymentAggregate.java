package com.phuchoccode.PaymentService.domain;

import com.phuchoccode.PaymentService.domain.event.*;
import com.phuchoccode.PaymentService.model.PaymentStatus;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

public class PaymentAggregate {

    private String paymentId;
    private String orderId;
    private PaymentStatus status;
    private String failureReason;

    // Số event đã áp dụng (gồm cả event đã lưu và event mới chưa lưu)
    private int version;
    private final List<PaymentEvent> uncommitted = new ArrayList<>();

    private PaymentAggregate() {}

    // ─── Tạo mới ──────────────────────────────────────────────

    public static PaymentAggregate request(String orderId) {
        var aggregate = new PaymentAggregate();
        aggregate.raise(new PaymentRequested(
                UUID.randomUUID().toString(), orderId, Instant.now()));
        return aggregate;
    }

    // ─── Dựng lại từ lịch sử (replay) — không sinh event mới ──

    public static PaymentAggregate rehydrate(List<PaymentEvent> history) {
        var aggregate = new PaymentAggregate();
        history.forEach(aggregate::apply);
        return aggregate;
    }

    // ─── Command: kiểm tra luật nghiệp vụ rồi mới raise event ─

    public void complete() {
        require(PaymentStatus.PROCESSING, "complete");
        raise(new PaymentCompleted(paymentId, orderId, Instant.now()));
    }

    public void fail(String reason) {
        require(PaymentStatus.PROCESSING, "fail");
        raise(new PaymentFailed(paymentId, orderId, reason, Instant.now()));
    }

    public void refund() {
        require(PaymentStatus.COMPLETED, "refund");
        raise(new PaymentRefunded(paymentId, orderId, Instant.now()));
    }

    // ─── Event handling ───────────────────────────────────────

    private void raise(PaymentEvent event) {
        apply(event);
        uncommitted.add(event);
    }

    // Chỗ DUY NHẤT thay đổi state. Replay và command đều đi qua đây.
    private void apply(PaymentEvent event) {
        switch (event) {
            case PaymentRequested e -> {
                this.paymentId = e.paymentId();
                this.orderId   = e.orderId();
                this.status    = PaymentStatus.PROCESSING;
            }
            case PaymentCompleted e -> this.status = PaymentStatus.COMPLETED;
            case PaymentFailed e -> {
                this.status        = PaymentStatus.FAILED;
                this.failureReason = e.reason();
            }
            case PaymentRefunded e -> this.status = PaymentStatus.REFUNDED;
        }
        this.version++;
    }

    private void require(PaymentStatus expected, String action) {
        if (status != expected) {
            throw new IllegalStateException(
                    "Cannot " + action + " payment in status " + status);
        }
    }

    // ─── Dùng cho repository ──────────────────────────────────

    public List<PaymentEvent> pullUncommittedEvents() {
        var events = List.copyOf(uncommitted);
        uncommitted.clear();
        return events;
    }

    // Phiên bản của stream tại thời điểm load (dùng cho optimistic concurrency)
    public int committedVersion() {
        return version - uncommitted.size();
    }

    // ─── Getters ──────────────────────────────────────────────

    public String paymentId()      { return paymentId; }
    public String orderId()        { return orderId; }
    public PaymentStatus status()  { return status; }
    public String failureReason()  { return failureReason; }
    public int version()           { return version; }
}