package com.chronosmart.order.service;

import com.chronosmart.order.domain.entity.OutboxEvent;

public interface OutboxService {

    void save(OutboxEvent outboxEvent);
}