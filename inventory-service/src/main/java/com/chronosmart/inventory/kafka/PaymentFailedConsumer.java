package com.chronosmart.inventory.kafka;

import org.slf4j.MDC;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import com.chronosmart.inventory.domain.event.PaymentFailedEvent;
import com.chronosmart.inventory.service.InventoryService;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@Component
@RequiredArgsConstructor
public class PaymentFailedConsumer {

    private final InventoryService inventoryService;

    @KafkaListener(
            topics = "payment.failed",
            groupId = "inventory-payment-failed-group-v1",
            properties = {
                    "spring.json.use.type.headers=false",
                    "spring.json.value.default.type=com.chronosmart.inventory.domain.event.PaymentFailedEvent"
            }
    )
    public void handle(PaymentFailedEvent event) {
        if (event.getTraceId() != null && !event.getTraceId().isBlank()) {
            MDC.put("traceId", event.getTraceId());
        }

        try {
            log.info("Received PaymentFailedEvent, orderId={}, paymentNo={}, reason={}",
                    event.getOrderId(), event.getPaymentNo(), event.getReason());

            inventoryService.releaseInventory(event);
        } finally {
            MDC.remove("traceId");
        }
    }
}