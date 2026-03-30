package com.chronosmart.order.kafka;

import org.slf4j.MDC;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import com.chronosmart.order.domain.event.PaymentFailedEvent;
import com.chronosmart.order.domain.event.PaymentSucceededEvent;
import com.chronosmart.order.service.OrderService;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Component
@RequiredArgsConstructor
@Slf4j
public class PaymentResultConsumer {

    private final OrderService orderService;

    @KafkaListener(
            topics = "payment.succeeded",
            groupId = "order-payment-group-v1",
            containerFactory = "paymentSucceededKafkaListenerContainerFactory"
    )
    public void handleSucceeded(PaymentSucceededEvent event) {
        bindTraceId(event.getTraceId());
        try {
            log.info("Received PaymentSucceededEvent, orderId={}, paymentNo={}, amount={}",
                    event.getOrderId(), event.getPaymentNo(), event.getAmount());

            orderService.completeOrder(event.getOrderId());
        } finally {
            MDC.remove("traceId");
        }
    }

    @KafkaListener(
            topics = "payment.failed",
            groupId = "order-payment-group-v1",
            containerFactory = "paymentFailedKafkaListenerContainerFactory"
    )
    public void handleFailed(PaymentFailedEvent event) {
        bindTraceId(event.getTraceId());
        try {
            log.info("Received PaymentFailedEvent, orderId={}, paymentNo={}, reason={}",
                    event.getOrderId(), event.getPaymentNo(), event.getReason());

            orderService.failOrder(event.getOrderId(), event.getReason());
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