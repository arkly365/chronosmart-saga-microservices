package com.chronosmart.order.service;

public interface IdempotencyService {

    boolean tryAcquireSubmitOrder(Long orderId, String requestMarker);

    void releaseSubmitOrder(Long orderId);

    String buildSubmitOrderKey(Long orderId);
}