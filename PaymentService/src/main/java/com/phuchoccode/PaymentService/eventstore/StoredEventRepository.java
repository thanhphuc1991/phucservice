package com.phuchoccode.PaymentService.eventstore;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;

public interface StoredEventRepository extends JpaRepository<StoredEvent, Long> {

    List<StoredEvent> findByStreamIdOrderByVersionAsc(String streamId);

    List<StoredEvent> findAllByOrderByPositionAsc();
}