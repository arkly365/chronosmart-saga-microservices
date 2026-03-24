package com.chronosmart.inventory.domain.event;


import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class RejectedItemPayload {
    private Long productId;
    private String productName;
    private Integer requestedQuantity;
    private Integer availableQuantity;
    private String rejectReason;
}