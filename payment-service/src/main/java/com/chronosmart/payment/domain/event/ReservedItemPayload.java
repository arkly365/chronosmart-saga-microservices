package com.chronosmart.payment.domain.event;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class ReservedItemPayload {

    private Long productId;
    private String productName;
    private Integer quantity;
    private Integer remainingQuantity;
}