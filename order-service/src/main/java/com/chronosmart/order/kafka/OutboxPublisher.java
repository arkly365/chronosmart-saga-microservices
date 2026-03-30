package com.chronosmart.order.kafka;

import java.time.LocalDateTime;
import java.util.List;

import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import com.chronosmart.order.domain.entity.OutboxEvent;
import com.chronosmart.order.domain.entity.OutboxStatus;
import com.chronosmart.order.repository.OutboxEventRepository;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@Component
@RequiredArgsConstructor
public class OutboxPublisher {

    private final OutboxEventRepository outboxEventRepository;
    private final OutboxKafkaPublisher outboxKafkaPublisher;

    @Scheduled(fixedDelay = 3000)
    public void publishNewEvents() {
        List<OutboxEvent> events = outboxEventRepository.findTop50ByStatusOrderByCreatedAtAsc(OutboxStatus.NEW);

        for (OutboxEvent event : events) {
            try {
                outboxKafkaPublisher.publish(event);

                event.setStatus(OutboxStatus.PUBLISHED);
                event.setPublishedAt(LocalDateTime.now());
                event.setLastError(null);

                outboxEventRepository.save(event);

                log.info("Outbox published successfully, outboxId={}, aggregateId={}, eventType={}",
                        event.getId(), event.getAggregateId(), event.getEventType());

            } catch (Exception ex) {
                event.setRetryCount(event.getRetryCount() + 1);
                event.setLastError(trim(ex.getMessage(), 1000));

                if (event.getRetryCount() >= 10) {
                    event.setStatus(OutboxStatus.FAILED);
                }

                outboxEventRepository.save(event);

                log.error("Outbox publish failed, outboxId={}, retryCount={}, error={}",
                        event.getId(), event.getRetryCount(), ex.getMessage(), ex);
            }
        }
    }

    private String trim(String value, int maxLength) {
        if (value == null) {
            return null;
        }
        return value.length() <= maxLength ? value : value.substring(0, maxLength);
    }
}