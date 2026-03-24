package com.chronosmart.inventory.domain.event;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;
import java.util.List;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class InventoryRejectedEvent {
    private String eventId;
    private String eventType;
    private LocalDateTime occurredAt;
    private String source;
    private String traceId;

    private Long orderId;
    private String orderNo;
    private String reason;

    private List<RejectedItemPayload> rejectedItems;
}