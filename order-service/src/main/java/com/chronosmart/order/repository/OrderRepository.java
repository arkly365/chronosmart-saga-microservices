package com.chronosmart.order.repository;

import com.chronosmart.order.domain.entity.Order;
import org.springframework.data.jpa.repository.EntityGraph;
import org.springframework.data.jpa.repository.JpaRepository;

public interface OrderRepository extends JpaRepository<Order, Long> {

    @EntityGraph(attributePaths = "items")
    java.util.Optional<Order> findWithItemsById(Long id);
}