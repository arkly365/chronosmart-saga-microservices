package com.chronosmart.payment.service;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.UUID;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.chronosmart.payment.api.response.PaymentQueryResponse;
import com.chronosmart.payment.domain.entity.Payment;
import com.chronosmart.payment.domain.entity.PaymentStatus;
import com.chronosmart.payment.domain.event.InventoryReservedEvent;
import com.chronosmart.payment.domain.event.PaymentFailedEvent;
import com.chronosmart.payment.domain.event.PaymentSucceededEvent;
import com.chronosmart.payment.dto.PaymentProcessResult;
import com.chronosmart.payment.kafka.PaymentEventProducer;
import com.chronosmart.payment.repository.PaymentRepository;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Service
@RequiredArgsConstructor
@Slf4j
public class PaymentService {

    private final PaymentRepository paymentRepository;
    private final PaymentEventProducer paymentEventProducer;

    public void handleInventoryReserved(InventoryReservedEvent event) {
        PaymentProcessResult result = processAndSave(event);

        if (result == null) {
            return;
        }

        publishResultEvent(result);
    }

    @Transactional
    protected PaymentProcessResult processAndSave(InventoryReservedEvent event) {
        if (paymentRepository.findByOrderId(event.getOrderId()).isPresent()) {
            log.warn("Payment already exists, skip processing. orderId={}", event.getOrderId());
            return null;
        }
        
        BigDecimal amount = event.getAmount();

        if (amount == null) {
            throw new IllegalArgumentException(
                    "InventoryReservedEvent.amount must not be null, orderId=" + event.getOrderId());
        }

        String paymentNo = buildPaymentNo(event.getOrderId());

        boolean success = amount.compareTo(new BigDecimal("5000")) <= 0;

        Payment payment = new Payment();
        payment.setOrderId(event.getOrderId());
        payment.setPaymentNo(paymentNo);
        payment.setAmount(amount);
        payment.setTraceId(event.getTraceId());

        if (success) {
            payment.setStatus(PaymentStatus.SUCCESS);
            paymentRepository.save(payment);

            return PaymentProcessResult.builder()
                    .orderId(event.getOrderId())
                    .paymentNo(paymentNo)
                    .amount(amount)
                    .status(PaymentStatus.SUCCESS)
                    .traceId(event.getTraceId())
                    .build();
        }

        payment.setStatus(PaymentStatus.FAILED);
        payment.setFailureReason("AMOUNT_EXCEEDED_LIMIT");
        paymentRepository.save(payment);

        return PaymentProcessResult.builder()
                .orderId(event.getOrderId())
                .paymentNo(paymentNo)
                .amount(amount)
                .status(PaymentStatus.FAILED)
                .traceId(event.getTraceId())
                .failureReason("AMOUNT_EXCEEDED_LIMIT")
                .build();
    }

    private void publishResultEvent(PaymentProcessResult result) {
        if (result.getStatus() == PaymentStatus.SUCCESS) {
            PaymentSucceededEvent succeededEvent = PaymentSucceededEvent.builder()
                    .eventId(UUID.randomUUID().toString())
                    .eventType("payment.succeeded")
                    .occurredAt(LocalDateTime.now())
                    .source("payment-service")
                    .traceId(result.getTraceId())
                    .orderId(result.getOrderId())
                    .paymentNo(result.getPaymentNo())
                    .amount(result.getAmount())
                    .build();

            paymentEventProducer.publishSucceeded(succeededEvent);
            return;
        }

        PaymentFailedEvent failedEvent = PaymentFailedEvent.builder()
                .eventId(UUID.randomUUID().toString())
                .eventType("payment.failed")
                .occurredAt(LocalDateTime.now())
                .source("payment-service")
                .traceId(result.getTraceId())
                .orderId(result.getOrderId())
                .paymentNo(result.getPaymentNo())
                .amount(result.getAmount())
                .reason(result.getFailureReason())
                .build();

        paymentEventProducer.publishFailed(failedEvent);
    }
    
    @Transactional(readOnly = true)
    public PaymentQueryResponse getByOrderId(Long orderId) {
        Payment payment = paymentRepository.findByOrderId(orderId)
            .orElseThrow(() -> new RuntimeException("Payment not found"));

        return new PaymentQueryResponse(
            payment.getOrderId(),
            payment.getPaymentNo(),
            payment.getAmount(),
            payment.getStatus().name(),
            payment.getFailureReason(),
            payment.getTraceId(),
            payment.getCreatedAt(),
            payment.getUpdatedAt()
        );
    }

    private String buildPaymentNo(Long orderId) {
        return "PAY-" + orderId + "-" + System.currentTimeMillis();
    }
}