package com.chronosmart.payment.api.response;

import java.math.BigDecimal;
import java.time.LocalDateTime;

public record PaymentQueryResponse(
	    Long orderId,
	    String paymentNo,
	    BigDecimal amount,
	    String status,
	    String failureReason,
	    String traceId,
	    LocalDateTime createdAt,
	    LocalDateTime updatedAt
	) {}