	package com.chronosmart.order.service;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import org.slf4j.MDC;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.chronosmart.order.domain.dto.CreateOrderItemRequest;
import com.chronosmart.order.domain.dto.CreateOrderRequest;
import com.chronosmart.order.domain.dto.OrderResponse;
import com.chronosmart.order.domain.entity.Order;
import com.chronosmart.order.domain.entity.OrderItem;
import com.chronosmart.order.domain.entity.OrderStatus;
import com.chronosmart.order.domain.entity.OutboxEvent;
import com.chronosmart.order.domain.entity.OutboxStatus;
import com.chronosmart.order.domain.entity.ProcessedEvent;
import com.chronosmart.order.domain.event.InventoryRejectedEvent;
import com.chronosmart.order.domain.event.InventoryReservedEvent;
import com.chronosmart.order.domain.event.OrderItemPayload;
import com.chronosmart.order.domain.event.OrderSubmittedEvent;
import com.chronosmart.order.exception.ResourceNotFoundException;
import com.chronosmart.order.kafka.OrderEventProducer;
import com.chronosmart.order.repository.OrderRepository;
import com.chronosmart.order.repository.ProcessedEventRepository;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@Service
@RequiredArgsConstructor
public class OrderService {
	private static final String RESERVED_CONSUMER = "order-inventory-reserved-consumer";
    private static final String REJECTED_CONSUMER = "order-inventory-rejected-consumer";

    private final OrderRepository orderRepository;
    private final OrderEventProducer orderEventProducer;
    private final ProcessedEventRepository processedEventRepository;
    private final OutboxService outboxService;
    private final ObjectMapper objectMapper;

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
    public OrderResponse  submitOrder(Long orderId) {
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
        
        OrderSubmittedEvent event = buildOrderSubmittedEvent(order, traceId);

        OutboxEvent outboxEvent = new OutboxEvent();
        outboxEvent.setAggregateType("ORDER");
        outboxEvent.setAggregateId(String.valueOf(order.getId()));
        outboxEvent.setEventType("ORDER_SUBMITTED");
        outboxEvent.setTopic("order.submitted");
        outboxEvent.setEventKey(String.valueOf(order.getId()));
        outboxEvent.setPayload(toJson(event));
        outboxEvent.setStatus(OutboxStatus.NEW);
        outboxEvent.setRetryCount(0);

        outboxService.save(outboxEvent);

        return OrderResponse.from(order);


//        OrderSubmittedEvent event = OrderSubmittedEvent.builder()
//                .eventId(UUID.randomUUID().toString())
//                .eventType("ORDER_SUBMITTED")
//                .occurredAt(LocalDateTime.now())
//                .source("order-service")
//                .traceId(traceId)
//                .orderId(order.getId())
//                .orderNo(order.getOrderNo())
//                .customerId(order.getCustomerId())
//                .totalAmount(order.getTotalAmount())
//                .items(order.getItems().stream().map(item ->
//                        OrderItemPayload.builder()
//                                .productId(item.getProductId())
//                                .productName(item.getProductName())
//                                .quantity(item.getQuantity())
//                                .unitPrice(item.getUnitPrice())
//                                .build()
//                ).toList())
//                .build();
//        
//
//        log.info("Publishing OrderSubmittedEvent, orderId={}, traceId={}", order.getId(), traceId);
//
//        orderEventProducer.publishOrderSubmitted(event);

//        return OrderResponse.from(order);
    }
    
    private OrderSubmittedEvent buildOrderSubmittedEvent(Order order, String traceId) {
        List<OrderItemPayload> items = order.getItems().stream()
                .map(item -> OrderItemPayload.builder()
                        .productId(item.getProductId())
                        .productName(item.getProductName())
                        .quantity(item.getQuantity())
                        .unitPrice(item.getUnitPrice())
                        .build())
                .toList();

        return OrderSubmittedEvent.builder()
                .eventId(UUID.randomUUID().toString())
                .eventType("ORDER_SUBMITTED")
                .occurredAt(LocalDateTime.now())
                .source("order-service")
                .traceId(traceId)
                .orderId(order.getId())
                .orderNo(order.getOrderNo())
                .customerId(order.getCustomerId())
                .totalAmount(order.getTotalAmount())
                .items(items)
                .build();
    }

    private String toJson(Object event) {
        try {
            return objectMapper.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize outbox payload", e);
        }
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

    @Transactional
    public void completeOrder(Long orderId) {
        Order order = orderRepository.findById(orderId)
                .orElseThrow(() -> new IllegalArgumentException("Order not found: " + orderId));

        if (order.getStatus() == OrderStatus.COMPLETED) {
            return;
        }

        if (order.getStatus() == OrderStatus.FAILED) {
            return;
        }

        order.setStatus(OrderStatus.COMPLETED);
    }
    
    @Transactional
    public void failOrder(Long orderId, String reason) {
        Order order = orderRepository.findById(orderId)
                .orElseThrow(() -> new IllegalArgumentException("Order not found: " + orderId));

        if (order.getStatus() == OrderStatus.COMPLETED) {
            return;
        }

        if (order.getStatus() == OrderStatus.FAILED) {
            return;
        }

        order.setStatus(OrderStatus.FAILED);
    }
    
}