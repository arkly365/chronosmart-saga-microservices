package com.chronosmart.order.controller;

import com.chronosmart.order.domain.dto.CreateOrderRequest;
import com.chronosmart.order.domain.dto.OrderResponse;
import com.chronosmart.order.exception.DuplicateSubmitException;
import com.chronosmart.order.service.IdempotencyService;
import com.chronosmart.order.service.OrderService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;

import org.slf4j.MDC;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

@RestController
@RequestMapping("/api/orders")
@RequiredArgsConstructor
public class OrderController {

    private final OrderService orderService;
    private final IdempotencyService idempotencyService;

    @PostMapping
    public OrderResponse createOrder(@Valid @RequestBody CreateOrderRequest request) {
        return orderService.createOrder(request);
    }

    @GetMapping("/{orderId}")
    public OrderResponse getOrder(@PathVariable Long orderId) {
        return orderService.getOrder(orderId);
    }

    @GetMapping
    public List<OrderResponse> getAllOrders() {
        return orderService.getAllOrders();
    }

    @PostMapping("/{orderId}/submit")
    public OrderResponse submitOrder(@PathVariable Long orderId) {
//        return orderService.submitOrder(orderId);
    	String requestMarker = Optional.ofNullable(MDC.get("traceId"))
                .filter(s -> !s.isBlank())
                .orElse(UUID.randomUUID().toString());

        boolean acquired = idempotencyService.tryAcquireSubmitOrder(orderId, requestMarker);
        if (!acquired) {
            throw new DuplicateSubmitException("Duplicate submit blocked for orderId=" + orderId);
        }

        try {
            return orderService.submitOrder(orderId);
        } catch (RuntimeException ex) {
            // 若本次 submit 根本沒成功建立業務效果，可釋放 key
            idempotencyService.releaseSubmitOrder(orderId);
            throw ex;
        }
    }
}