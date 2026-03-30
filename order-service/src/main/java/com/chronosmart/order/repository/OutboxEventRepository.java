package com.chronosmart.order.repository;

import java.util.List;

import org.springframework.data.jpa.repository.JpaRepository;

import com.chronosmart.order.domain.entity.OutboxEvent;
import com.chronosmart.order.domain.entity.OutboxStatus;

public interface OutboxEventRepository extends JpaRepository<OutboxEvent, Long> {

    List<OutboxEvent> findTop50ByStatusOrderByCreatedAtAsc(OutboxStatus status);
}