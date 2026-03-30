package com.chronosmart.inventory.service;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.chronosmart.inventory.domain.entity.InventoryItem;
import com.chronosmart.inventory.domain.entity.InventoryReservation;
import com.chronosmart.inventory.domain.entity.ProcessedEvent;
import com.chronosmart.inventory.domain.entity.ReservationStatus;
import com.chronosmart.inventory.domain.event.InventoryRejectedEvent;
import com.chronosmart.inventory.domain.event.InventoryReleasedEvent;
import com.chronosmart.inventory.domain.event.InventoryReservedEvent;
import com.chronosmart.inventory.domain.event.OrderItemPayload;
import com.chronosmart.inventory.domain.event.OrderSubmittedEvent;
import com.chronosmart.inventory.domain.event.PaymentFailedEvent;
import com.chronosmart.inventory.domain.event.RejectedItemPayload;
import com.chronosmart.inventory.domain.event.ReleasedItemPayload;
import com.chronosmart.inventory.domain.event.ReservedItemPayload;
import com.chronosmart.inventory.kafka.InventoryEventProducer;
import com.chronosmart.inventory.repository.InventoryRepository;
import com.chronosmart.inventory.repository.InventoryReservationRepository;
import com.chronosmart.inventory.repository.ProcessedEventRepository;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@Service
@RequiredArgsConstructor
public class InventoryService {

	private static final String CONSUMER_NAME = "inventory-order-submitted-consumer";
    private final InventoryRepository repository;
    private final InventoryEventProducer inventoryEventProducer;
    private final ProcessedEventRepository processedEventRepository;
    private final InventoryReservationRepository inventoryReservationRepository;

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
            
            saveReservation(event, item);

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
    
    private void saveReservation(OrderSubmittedEvent sourceEvent, OrderItemPayload item) {
        InventoryReservation reservation = new InventoryReservation();
        reservation.setOrderId(sourceEvent.getOrderId());
        reservation.setOrderNo(sourceEvent.getOrderNo());
        reservation.setProductId(item.getProductId());
        reservation.setProductName(item.getProductName());
        reservation.setReservedQuantity(item.getQuantity());
        reservation.setStatus(ReservationStatus.RESERVED);
        reservation.setTraceId(sourceEvent.getTraceId());

        inventoryReservationRepository.save(reservation);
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
                .amount(sourceEvent.getTotalAmount())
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
    
    
    @Transactional
    public void releaseInventory(PaymentFailedEvent event) {
        List<InventoryReservation> reservations =
                inventoryReservationRepository.findByOrderIdAndStatus(
                        event.getOrderId(), ReservationStatus.RESERVED);

        if (reservations.isEmpty()) {
            log.warn("No RESERVED inventory reservations found, skip release. orderId={}", event.getOrderId());
            return;
        }

        List<ReleasedItemPayload> releasedItems = new ArrayList<>();

        for (InventoryReservation reservation : reservations) {
            InventoryItem inventory = repository.findByProductId(reservation.getProductId())
                    .orElseThrow(() -> new IllegalStateException(
                            "Inventory not found for productId=" + reservation.getProductId()));

            inventory.setAvailableQuantity(inventory.getAvailableQuantity() + reservation.getReservedQuantity());
            inventory.setReservedQuantity(inventory.getReservedQuantity() - reservation.getReservedQuantity());
            repository.save(inventory);

            reservation.setStatus(ReservationStatus.RELEASED);
            reservation.setReleasedAt(LocalDateTime.now());
            inventoryReservationRepository.save(reservation);

            releasedItems.add(
                    ReleasedItemPayload.builder()
                            .productId(reservation.getProductId())
                            .productName(reservation.getProductName())
                            .quantity(reservation.getReservedQuantity())
                            .availableQuantity(inventory.getAvailableQuantity())
                            .build()
            );
        }

        InventoryReleasedEvent releasedEvent = InventoryReleasedEvent.builder()
                .eventId(UUID.randomUUID().toString())
                .eventType("INVENTORY_RELEASED")
                .occurredAt(LocalDateTime.now())
                .source("inventory-service")
                .traceId(event.getTraceId())
                .orderId(event.getOrderId())
                .orderNo(reservations.get(0).getOrderNo())
                .reason(event.getReason())
                .releasedItems(releasedItems)
                .build();

        inventoryEventProducer.publishReleased(releasedEvent);

        log.info("Inventory released successfully, orderId={}, releasedCount={}",
                event.getOrderId(), releasedItems.size());
    }
}