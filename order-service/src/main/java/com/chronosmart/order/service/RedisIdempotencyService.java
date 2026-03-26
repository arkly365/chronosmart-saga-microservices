package com.chronosmart.order.service;

import java.time.Duration;

import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class RedisIdempotencyService implements IdempotencyService {

    private final StringRedisTemplate stringRedisTemplate;

    @Value("${app.idempotency.submit-order-ttl-seconds:300}")
    private long submitOrderTtlSeconds;

    @Override
    public boolean tryAcquireSubmitOrder(Long orderId, String requestMarker) {
        String key = buildSubmitOrderKey(orderId);
        Boolean success = stringRedisTemplate.opsForValue()
                .setIfAbsent(key, requestMarker, Duration.ofSeconds(submitOrderTtlSeconds));
        return Boolean.TRUE.equals(success);
    }

    @Override
    public void releaseSubmitOrder(Long orderId) {
        stringRedisTemplate.delete(buildSubmitOrderKey(orderId));
    }

    @Override
    public String buildSubmitOrderKey(Long orderId) {
        return "idem:submit-order:" + orderId;
    }
}