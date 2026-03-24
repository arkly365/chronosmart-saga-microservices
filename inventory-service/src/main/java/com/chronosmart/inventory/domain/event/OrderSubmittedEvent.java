package com.chronosmart.inventory.domain.event;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class OrderSubmittedEvent {
    private String eventId;
    private String eventType;
    private LocalDateTime occurredAt;
    private String source;
    private String traceId;

    private Long orderId;
    private String orderNo;
    private Long customerId;
    private BigDecimal totalAmount;
    private List<OrderItemPayload> items;
}