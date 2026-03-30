package com.chronosmart.inventory.domain.event;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ReleasedItemPayload {
    private Long productId;
    private String productName;
    private Integer quantity;
    private Integer availableQuantity;
}