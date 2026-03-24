package com.chronosmart.inventory.domain.event;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ReservedItemPayload {
    private Long productId;
    private String productName;
    private Integer quantity;
    private Integer remainingQuantity;
}