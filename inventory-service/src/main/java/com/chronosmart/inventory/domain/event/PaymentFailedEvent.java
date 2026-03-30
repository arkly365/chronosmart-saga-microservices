package com.chronosmart.inventory.domain.event;

import java.math.BigDecimal;
import java.time.LocalDateTime;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class PaymentFailedEvent {
    private String eventId;
    private String eventType;
    private LocalDateTime occurredAt;
    private String source;
    private String traceId;

    private Long orderId;
    private String paymentNo;
    private BigDecimal amount;
    private String reason;
}