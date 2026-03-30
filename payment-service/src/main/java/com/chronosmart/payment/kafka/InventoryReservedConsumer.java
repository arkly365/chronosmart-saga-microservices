package com.chronosmart.payment.kafka;

import org.slf4j.MDC;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import com.chronosmart.payment.domain.event.InventoryReservedEvent;
import com.chronosmart.payment.service.PaymentService;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Component
@RequiredArgsConstructor
@Slf4j
public class InventoryReservedConsumer {

    private final PaymentService paymentService;

    @KafkaListener(topics = "inventory.reserved", groupId = "payment-group-v1")
    public void handle(InventoryReservedEvent event) {
    	log.info("Received InventoryReservedEvent: {}", event);
        if (event.getTraceId() != null && !event.getTraceId().isBlank()) {
            MDC.put("traceId", event.getTraceId());
        }

        try {
            log.info("Received InventoryReservedEvent, orderId={}, amount={}",
                    event.getOrderId(), event.getAmount());

            paymentService.handleInventoryReserved(event);
        } finally {
            MDC.remove("traceId");
        }
    }
}