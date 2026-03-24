package com.chronosmart.inventory.service;

import com.chronosmart.inventory.domain.entity.InventoryItem;
import com.chronosmart.inventory.domain.entity.ProcessedEvent;
import com.chronosmart.inventory.domain.event.*;
import com.chronosmart.inventory.kafka.InventoryEventProducer;
import com.chronosmart.inventory.kafka.OrderSubmittedConsumer;
import com.chronosmart.inventory.repository.InventoryRepository;
import com.chronosmart.inventory.repository.ProcessedEventRepository;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class InventoryService {

	private static final String CONSUMER_NAME = "inventory-order-submitted-consumer";
    private final InventoryRepository repository;
    private final InventoryEventProducer inventoryEventProducer;
    private final ProcessedEventRepository processedEventRepository;

    @Transactional(readOnly = true)
    public List<InventoryItem> getAllInventory() {
        return repository.findAll();
    }

    @Transactional(readOnly = true)
    public InventoryItem getByProductId(Long productId) {
        return repository.findByProductId(productId)
                .orElseThrow(() -> new IllegalArgumentException(
                        "Inventory not found: productId=" + productId));
    }

    @Transactional
    public void processOrder(OrderSubmittedEvent event) {
    	log.info("Start inventory processing: eventId={}, orderId={}", event.getEventId(), event.getOrderId());

        if (processedEventRepository.existsByEventIdAndConsumerName(event.getEventId(), CONSUMER_NAME)) {
            log.warn("Duplicate event ignored in inventory-service: eventId={}, orderId={}",
                    event.getEventId(), event.getOrderId());
            return;
        }
        
//        //暫時錯誤
//        for (OrderItemPayload item : event.getItems()) {
//            if (item.getProductId().equals(9999L)) {
//                throw new RuntimeException("Simulated inventory processing failure for productId=9999");
//            }
//        }
        
        List<RejectedItemPayload> rejectedItems = new ArrayList<>();

        for (OrderItemPayload item : event.getItems()) {
            InventoryItem inventory = repository.findByProductIdForUpdate(item.getProductId())
                    .orElseThrow(() -> new IllegalStateException(
                            "Inventory not found for productId=" + item.getProductId()));

            if (inventory.getAvailableQuantity() < item.getQuantity()) {
                rejectedItems.add(
                        RejectedItemPayload.builder()
                                .productId(item.getProductId())
                                .productName(item.getProductName())
                                .requestedQuantity(item.getQuantity())
                                .availableQuantity(inventory.getAvailableQuantity())
                                .rejectReason("INSUFFICIENT_STOCK")
                                .build()
                );
            }
        }

        if (!rejectedItems.isEmpty()) {
            publishRejectedEvent(event, rejectedItems);
            return;
        }

        List<ReservedItemPayload> reservedItems = new ArrayList<>();

        for (OrderItemPayload item : event.getItems()) {
            InventoryItem inventory = repository.findByProductIdForUpdate(item.getProductId())
                    .orElseThrow(() -> new IllegalStateException(
                            "Inventory not found for productId=" + item.getProductId()));

            inventory.setAvailableQuantity(inventory.getAvailableQuantity() - item.getQuantity());
            inventory.setReservedQuantity(inventory.getReservedQuantity() + item.getQuantity());
            repository.save(inventory);

            reservedItems.add(
                    ReservedItemPayload.builder()
                            .productId(item.getProductId())
                            .productName(item.getProductName())
                            .quantity(item.getQuantity())
                            .remainingQuantity(inventory.getAvailableQuantity())
                            .build()
            );
        }

        publishReservedEvent(event, reservedItems);
        saveProcessedEvent(event.getEventId());
        
        log.info("Inventory reserved successfully: eventId={}, orderId={}", event.getEventId(), event.getOrderId());        
    }
    
    private void saveProcessedEvent(String eventId) {
        ProcessedEvent processedEvent = new ProcessedEvent();
        processedEvent.setEventId(eventId);
        processedEvent.setConsumerName(CONSUMER_NAME);
        processedEvent.setProcessedAt(LocalDateTime.now());
        processedEventRepository.save(processedEvent);
    }

    private void publishReservedEvent(OrderSubmittedEvent sourceEvent, List<ReservedItemPayload> reservedItems) {
        InventoryReservedEvent event = InventoryReservedEvent.builder()
                .eventId(UUID.randomUUID().toString())
                .eventType("INVENTORY_RESERVED")
                .occurredAt(LocalDateTime.now())
                .source("inventory-service")
                .traceId(sourceEvent.getTraceId())
                .orderId(sourceEvent.getOrderId())
                .orderNo(sourceEvent.getOrderNo())
                .reservedItems(reservedItems)
                .build();

        inventoryEventProducer.publishReserved(event);
    }

    private void publishRejectedEvent(OrderSubmittedEvent sourceEvent, List<RejectedItemPayload> rejectedItems) {
        InventoryRejectedEvent event = InventoryRejectedEvent.builder()
                .eventId(UUID.randomUUID().toString())
                .eventType("INVENTORY_REJECTED")
                .occurredAt(LocalDateTime.now())
                .source("inventory-service")
                .traceId(sourceEvent.getTraceId())
                .orderId(sourceEvent.getOrderId())
                .orderNo(sourceEvent.getOrderNo())
                .reason("INSUFFICIENT_STOCK")
                .rejectedItems(rejectedItems)
                .build();

        inventoryEventProducer.publishRejected(event);
    }
    
    @Transactional
    public void releaseInventory(Long orderId) {
        // TODO Phase 5:
        // 之後接 OrderCancelledEvent / PaymentFailedEvent 時，
        // 依 orderId 找到曾保留的項目，再把 reservedQuantity 扣回 availableQuantity
        log.info("releaseInventory placeholder called, orderId={}", orderId);
    }
    
}