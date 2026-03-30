package com.chronosmart.order.service;

import org.springframework.stereotype.Service;

import com.chronosmart.order.domain.entity.OutboxEvent;
import com.chronosmart.order.repository.OutboxEventRepository;

import lombok.RequiredArgsConstructor;

@Service
@RequiredArgsConstructor
public class OutboxServiceImpl implements OutboxService {

    private final OutboxEventRepository outboxEventRepository;

    @Override
    public void save(OutboxEvent outboxEvent) {
        outboxEventRepository.save(outboxEvent);
    }
}