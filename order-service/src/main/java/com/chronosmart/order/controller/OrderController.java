package com.chronosmart.order.controller;

import com.chronosmart.order.domain.dto.CreateOrderRequest;
import com.chronosmart.order.domain.dto.OrderResponse;
import com.chronosmart.order.service.OrderService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/api/orders")
@RequiredArgsConstructor
public class OrderController {

    private final OrderService orderService;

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
        return orderService.submitOrder(orderId);
    }
}