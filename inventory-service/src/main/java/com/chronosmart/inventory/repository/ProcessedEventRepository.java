package com.chronosmart.inventory.repository;

import com.chronosmart.inventory.domain.entity.ProcessedEvent;
import org.springframework.data.jpa.repository.JpaRepository;

public interface ProcessedEventRepository extends JpaRepository<ProcessedEvent, Long> {

    boolean existsByEventIdAndConsumerName(String eventId, String consumerName);
}