package com.chronosmart.inventory.kafka;

import org.slf4j.MDC;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import com.chronosmart.inventory.domain.event.OrderSubmittedEvent;
import com.chronosmart.inventory.service.InventoryService;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@Component
@RequiredArgsConstructor
public class OrderSubmittedConsumer {

    private final InventoryService inventoryService;

    @KafkaListener(topics = "order.submitted", groupId = "inventory-group-v3" , concurrency = "2")
    public void handle(OrderSubmittedEvent event) {
    	String traceId = event.getTraceId();

        if (traceId != null && !traceId.isBlank()) {
            MDC.put("traceId", traceId);
        }
        
        try {
            log.info("Received OrderSubmittedEvent, orderId={}, traceId={}",
                    event.getOrderId(), event.getTraceId());

            inventoryService.processOrder(event);

        } finally {
            MDC.remove("traceId");
        }
    }
}