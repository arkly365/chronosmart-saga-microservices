package com.chronosmart.order.kafka;

import org.slf4j.MDC;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import com.chronosmart.order.domain.event.InventoryRejectedEvent;
import com.chronosmart.order.domain.event.InventoryReservedEvent;
import com.chronosmart.order.service.OrderService;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@Component
@RequiredArgsConstructor
public class InventoryEventConsumer {

    private final OrderService orderService;

    @KafkaListener(
            topics = "inventory.reserved",
            groupId = "order-group-v3",
            properties = {
                    "spring.json.use.type.headers=false",
                    "spring.json.value.default.type=com.chronosmart.order.domain.event.InventoryReservedEvent"
            }
    )
    public void handleReserved(InventoryReservedEvent event) {
    	  log.info("Inventory reserved received, waiting for payment result. orderId={}", event.getOrderId());
    
    }

    @KafkaListener(
            topics = "inventory.rejected",
            groupId = "order-group-v3",
            properties = {
                    "spring.json.use.type.headers=false",
                    "spring.json.value.default.type=com.chronosmart.order.domain.event.InventoryRejectedEvent"
            }
    )
    public void handleRejected(InventoryRejectedEvent event) {
    	bindTraceId(event.getTraceId());
        try {
            log.info("Received InventoryRejectedEvent: orderId={}, traceId={}",
                    event.getOrderId(), event.getTraceId());
            orderService.rejectOrder(event);
        } finally {
            MDC.remove("traceId");
        }
    }
    
    private void bindTraceId(String traceId) {
        if (traceId != null && !traceId.isBlank()) {
            MDC.put("traceId", traceId);
        }
    }
}