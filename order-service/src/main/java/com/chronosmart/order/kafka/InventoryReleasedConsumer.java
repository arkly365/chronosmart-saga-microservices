package com.chronosmart.order.kafka;

import org.slf4j.MDC;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import com.chronosmart.order.domain.event.InventoryReleasedEvent;

import lombok.extern.slf4j.Slf4j;

@Slf4j
@Component
public class InventoryReleasedConsumer {

    @KafkaListener(
            topics = "inventory.released",
            groupId = "order-inventory-released-group-v1",
            properties = {
                    "spring.json.use.type.headers=false",
                    "spring.json.value.default.type=com.chronosmart.order.domain.event.InventoryReleasedEvent"
            }
    )
    public void handle(InventoryReleasedEvent event) {
        bindTraceId(event.getTraceId());
        try {
            log.info("Received InventoryReleasedEvent, orderId={}, orderNo={}, reason={}, releasedItems={}",
                    event.getOrderId(),
                    event.getOrderNo(),
                    event.getReason(),
                    event.getReleasedItems() == null ? 0 : event.getReleasedItems().size());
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