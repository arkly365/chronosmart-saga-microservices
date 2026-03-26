package com.chronosmart.order.kafka;

import com.chronosmart.order.domain.event.OrderSubmittedEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class OrderEventProducer {

    private static final String ORDER_SUBMITTED_TOPIC = "order.submitted";

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public void publishOrderSubmitted(OrderSubmittedEvent event) {
//        kafkaTemplate.send(ORDER_SUBMITTED_TOPIC, String.valueOf(event.getOrderId()), event);
        
        int partition = (int) (event.getOrderId() % 2);

        kafkaTemplate.send(
        		ORDER_SUBMITTED_TOPIC,
                partition,
                String.valueOf(event.getOrderId()),
                event
        );
        
        log.info("Published OrderSubmittedEvent: orderId={}, traceId={}, orderNo={}", event.getOrderId(), event.getTraceId(), event.getOrderNo());
    }
}