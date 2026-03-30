package com.chronosmart.payment.dto;
import java.math.BigDecimal;

import com.chronosmart.payment.domain.entity.PaymentStatus;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class PaymentProcessResult {

    private Long orderId;
    private String paymentNo;
    private BigDecimal amount;
    private PaymentStatus status;
    private String traceId;
    private String failureReason;
}