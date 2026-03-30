package com.chronosmart.inventory.kafka;

import com.chronosmart.inventory.domain.event.InventoryRejectedEvent;
import com.chronosmart.inventory.domain.event.InventoryReleasedEvent;
import com.chronosmart.inventory.domain.event.InventoryReservedEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class InventoryEventProducer {

    private static final String INVENTORY_RESERVED_TOPIC = "inventory.reserved";
    private static final String INVENTORY_REJECTED_TOPIC = "inventory.rejected";

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public void publishReserved(InventoryReservedEvent event) {
        kafkaTemplate.send(INVENTORY_RESERVED_TOPIC, String.valueOf(event.getOrderId()), event);
        log.info("Published InventoryReservedEvent: orderId={}, traceId={}, orderNo={}",
                event.getOrderId(), event.getTraceId() , event.getOrderNo());
    }

    public void publishRejected(InventoryRejectedEvent event) {
        kafkaTemplate.send(INVENTORY_REJECTED_TOPIC, String.valueOf(event.getOrderId()), event);
        log.info("Published InventoryRejectedEvent: orderId={}, traceId={}, orderNo={}, reason={}",
                event.getOrderId(),event.getTraceId() , event.getOrderNo(), event.getReason());
    }
    
    public void publishReleased(InventoryReleasedEvent event) {
        kafkaTemplate.send("inventory.released", String.valueOf(event.getOrderId()), event);
        log.info("Published InventoryReleasedEvent: orderId={}, reason={}",
                event.getOrderId(), event.getReason());
    }
}