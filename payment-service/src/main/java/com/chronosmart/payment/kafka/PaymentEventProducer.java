package com.chronosmart.payment.kafka;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import com.chronosmart.payment.domain.event.PaymentFailedEvent;
import com.chronosmart.payment.domain.event.PaymentSucceededEvent;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Component
@RequiredArgsConstructor
@Slf4j
public class PaymentEventProducer {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public void publishSucceeded(PaymentSucceededEvent event) {
        log.info("Publishing PaymentSucceededEvent, orderId={}, paymentNo={}",
                event.getOrderId(), event.getPaymentNo());

        kafkaTemplate.send("payment.succeeded", String.valueOf(event.getOrderId()), event);
    }

    public void publishFailed(PaymentFailedEvent event) {
        log.info("Publishing PaymentFailedEvent, orderId={}, paymentNo={}, reason={}",
                event.getOrderId(), event.getPaymentNo(), event.getReason());

        kafkaTemplate.send("payment.failed", String.valueOf(event.getOrderId()), event);
    }
}