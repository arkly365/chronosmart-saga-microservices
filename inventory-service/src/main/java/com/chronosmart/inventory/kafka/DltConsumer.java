package com.chronosmart.inventory.kafka;

import com.chronosmart.inventory.domain.event.OrderSubmittedEvent;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class DltConsumer {

    @KafkaListener(topics = "order.submitted.DLT", groupId = "inventory-dlt-group")
    public void handleOrderSubmittedDlt(OrderSubmittedEvent event) {
        if (event.getTraceId() != null && !event.getTraceId().isBlank()) {
            MDC.put("traceId", event.getTraceId());
        }

        try {
            log.error("Received DLT event: eventId={}, orderId={}, traceId={}",
                    event.getEventId(), event.getOrderId(), event.getTraceId());
        } finally {
            MDC.remove("traceId");
        }
    }
}