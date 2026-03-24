package com.chronosmart.order.service;

import com.chronosmart.order.domain.dto.CreateOrderItemRequest;
import com.chronosmart.order.domain.dto.CreateOrderRequest;
import com.chronosmart.order.domain.dto.OrderResponse;
import com.chronosmart.order.domain.entity.Order;
import com.chronosmart.order.domain.entity.OrderItem;
import com.chronosmart.order.domain.entity.OrderStatus;
import com.chronosmart.order.domain.entity.ProcessedEvent;
import com.chronosmart.order.domain.event.InventoryRejectedEvent;
import com.chronosmart.order.domain.event.InventoryReservedEvent;
import com.chronosmart.order.domain.event.OrderItemPayload;
import com.chronosmart.order.domain.event.OrderSubmittedEvent;
import com.chronosmart.order.exception.ResourceNotFoundException;
import com.chronosmart.order.kafka.OrderEventProducer;
import com.chronosmart.order.repository.OrderRepository;
import com.chronosmart.order.repository.ProcessedEventRepository;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import org.slf4j.MDC;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class OrderService {
	private static final String RESERVED_CONSUMER = "order-inventory-reserved-consumer";
    private static final String REJECTED_CONSUMER = "order-inventory-rejected-consumer";

    private final OrderRepository orderRepository;
    private final OrderEventProducer orderEventProducer;
    private final ProcessedEventRepository processedEventRepository;

    @Transactional
    public OrderResponse createOrder(CreateOrderRequest request) {
        Order order = Order.builder()
                .orderNo(generateOrderNo())
                .customerId(request.getCustomerId())
                .status(OrderStatus.DRAFT)
                .totalAmount(BigDecimal.ZERO)
                .build();

        BigDecimal totalAmount = BigDecimal.ZERO;

        for (CreateOrderItemRequest itemRequest : request.getItems()) {
            BigDecimal subtotal = itemRequest.getUnitPrice()
                    .multiply(BigDecimal.valueOf(itemRequest.getQuantity()));

            OrderItem item = OrderItem.builder()
                    .productId(itemRequest.getProductId())
                    .productName(itemRequest.getProductName())
                    .quantity(itemRequest.getQuantity())
                    .unitPrice(itemRequest.getUnitPrice())
                    .subtotal(subtotal)
                    .build();

            order.addItem(item);
            totalAmount = totalAmount.add(subtotal);
        }

        order.setTotalAmount(totalAmount);

        Order saved = orderRepository.save(order);
        return OrderResponse.from(saved);
    }

    @Transactional(readOnly = true)
    public OrderResponse getOrder(Long orderId) {
        Order order = orderRepository.findWithItemsById(orderId)
                .orElseThrow(() -> new ResourceNotFoundException("Order not found: " + orderId));
        return OrderResponse.from(order);
    }

    @Transactional(readOnly = true)
    public List<OrderResponse> getAllOrders() {
        return orderRepository.findAll()
                .stream()
                .map(order -> orderRepository.findWithItemsById(order.getId()).orElse(order))
                .map(OrderResponse::from)
                .toList();
    }

    @Transactional
    public OrderResponse submitOrder(Long orderId) {
        Order order = orderRepository.findWithItemsById(orderId)
                .orElseThrow(() -> new ResourceNotFoundException("Order not found: " + orderId));

        // 1. 已經送出，直接回傳，不重送 Kafka
        if (order.getStatus() == OrderStatus.SUBMITTED) {
            return OrderResponse.from(order);
        }

        // 2. 只有 DRAFT 可以第一次 submit
        if (order.getStatus() != OrderStatus.DRAFT) {
            throw new IllegalStateException(
                    "Only DRAFT order can be submitted. Current status: " + order.getStatus());
        }

        order.setStatus(OrderStatus.SUBMITTED);
        
        String traceId = Optional.ofNullable(MDC.get("traceId"))
                .filter(s -> !s.isBlank())
                .orElse(UUID.randomUUID().toString());


        OrderSubmittedEvent event = OrderSubmittedEvent.builder()
                .eventId(UUID.randomUUID().toString())
                .eventType("ORDER_SUBMITTED")
                .occurredAt(LocalDateTime.now())
                .source("order-service")
                .traceId(traceId)
                .orderId(order.getId())
                .orderNo(order.getOrderNo())
                .customerId(order.getCustomerId())
                .totalAmount(order.getTotalAmount())
                .items(order.getItems().stream().map(item ->
                        OrderItemPayload.builder()
                                .productId(item.getProductId())
                                .productName(item.getProductName())
                                .quantity(item.getQuantity())
                                .unitPrice(item.getUnitPrice())
                                .build()
                ).toList())
                .build();
        

        log.info("Publishing OrderSubmittedEvent, orderId={}, traceId={}", order.getId(), traceId);

        orderEventProducer.publishOrderSubmitted(event);

        return OrderResponse.from(order);
    }

    private String generateOrderNo() {
        return "ORD-" + System.currentTimeMillis();
    }
    
    @Transactional
    public void confirmOrder(InventoryReservedEvent event) {
    	 if (processedEventRepository.existsByEventIdAndConsumerName(event.getEventId(), RESERVED_CONSUMER)) {
             log.warn("Duplicate inventory.reserved ignored: eventId={}, orderId={}",
                     event.getEventId(), event.getOrderId());
             return;
         }
    	 
        Order order = orderRepository.findWithItemsById(event.getOrderId())
                .orElseThrow(() -> new ResourceNotFoundException("Order not found: " + event.getOrderId()));

        if (order.getStatus() == OrderStatus.CONFIRMED) {
            log.info("Order already CONFIRMED, orderId={}", event.getOrderId());
        } else {
            order.setStatus(OrderStatus.CONFIRMED);
            orderRepository.save(order);
            log.info("Order confirmed, orderId={}", event.getOrderId());
        }

        saveProcessedEvent(event.getEventId(), RESERVED_CONSUMER);
    }

    @Transactional
    public void rejectOrder(InventoryRejectedEvent event) {
    	if (processedEventRepository.existsByEventIdAndConsumerName(event.getEventId(), REJECTED_CONSUMER)) {
            log.warn("Duplicate inventory.rejected ignored: eventId={}, orderId={}",
                    event.getEventId(), event.getOrderId());
            return;
        }
    	
        Order order = orderRepository.findWithItemsById(event.getOrderId())
                .orElseThrow(() -> new ResourceNotFoundException("Order not found: " + event.getOrderId()));

        if (order.getStatus() == OrderStatus.REJECTED) {
            log.info("Order already REJECTED, orderId={}", event.getOrderId());
        } else {
            order.setStatus(OrderStatus.REJECTED);
            orderRepository.save(order);
            log.info("Order rejected, orderId={}", event.getOrderId());
        }

        saveProcessedEvent(event.getEventId(), REJECTED_CONSUMER);
    }
    
    private void saveProcessedEvent(String eventId, String consumerName) {
        ProcessedEvent processedEvent = new ProcessedEvent();
        processedEvent.setEventId(eventId);
        processedEvent.setConsumerName(consumerName);
        processedEvent.setProcessedAt(LocalDateTime.now());
        processedEventRepository.save(processedEvent);
    }

    
}