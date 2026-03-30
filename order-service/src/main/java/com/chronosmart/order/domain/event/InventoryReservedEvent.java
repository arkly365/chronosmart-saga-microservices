package com.chronosmart.order.domain.event;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class InventoryReservedEvent {
    private String eventId;
    private String eventType;
    private LocalDateTime occurredAt;
    private String source;
    private String traceId;

    private Long orderId;
    private String orderNo;
    private BigDecimal amount;
    
    private List<ReservedItemPayload> reservedItems;
}