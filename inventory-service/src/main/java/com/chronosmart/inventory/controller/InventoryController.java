package com.chronosmart.inventory.controller;

import java.util.List;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.chronosmart.inventory.domain.entity.InventoryItem;
import com.chronosmart.inventory.service.InventoryService;

import lombok.RequiredArgsConstructor;

@RestController
@RequestMapping("/api/inventory")
@RequiredArgsConstructor
public class InventoryController {

    private final InventoryService inventoryService;

    @GetMapping
    public List<InventoryItem> getAll() {
        return inventoryService.getAllInventory();
    }

    @GetMapping("/{productId}")
    public InventoryItem getByProductId(@PathVariable Long productId) {
        return inventoryService.getByProductId(productId);
    }
}