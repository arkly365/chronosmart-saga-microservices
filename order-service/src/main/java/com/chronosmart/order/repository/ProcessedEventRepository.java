package com.chronosmart.order.repository;

import com.chronosmart.order.domain.entity.ProcessedEvent;
import org.springframework.data.jpa.repository.JpaRepository;

public interface ProcessedEventRepository extends JpaRepository<ProcessedEvent, Long> {

    boolean existsByEventIdAndConsumerName(String eventId, String consumerName);
}