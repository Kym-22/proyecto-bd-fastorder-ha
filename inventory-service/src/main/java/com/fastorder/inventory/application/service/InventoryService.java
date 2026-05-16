package com.fastorder.inventory.application.service;

import com.fastorder.inventory.application.dto.response.InventoryItemResponse;
import com.fastorder.inventory.domain.model.InventoryItem;
import com.fastorder.inventory.domain.repository.InventoryItemRepository;
import jakarta.persistence.EntityNotFoundException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
@Transactional(readOnly = true)
public class InventoryService {

    private final InventoryItemRepository inventoryItemRepository;

    public List<InventoryItemResponse> findAll() {
        return inventoryItemRepository.findAll().stream()
                .map(this::toResponse)
                .toList();
    }

    public InventoryItemResponse findByMenuItemId(UUID menuItemId) {
        return inventoryItemRepository.findByMenuItemId(menuItemId)
                .map(this::toResponse)
                .orElseThrow(() -> new EntityNotFoundException("Inventario no encontrado para menuItemId: " + menuItemId));
    }

    public List<InventoryItemResponse> findLowStock() {
        return inventoryItemRepository.findLowStockItems().stream()
                .map(this::toResponse)
                .toList();
    }

    @Transactional
    public InventoryItemResponse adjustStock(UUID menuItemId, int quantity, String unit) {
        if (quantity == 0) {
            throw new IllegalArgumentException("quantity no puede ser cero");
        }
        if (unit == null || unit.isBlank()) {
            throw new IllegalArgumentException("unit es obligatorio");
        }

        InventoryItem item = inventoryItemRepository.findByMenuItemId(menuItemId)
                .orElseThrow(() -> new EntityNotFoundException("Inventario no encontrado: " + menuItemId));

        int newQuantity = item.getQuantityAvailable() + quantity;
        if (newQuantity < 0) {
            throw new IllegalArgumentException(
                    "El ajuste resultaría en stock negativo: disponible=" +
                    item.getQuantityAvailable() + ", delta=" + quantity);
        }

        item.setQuantityAvailable(newQuantity);
        item.setUnit(unit);
        InventoryItem saved = inventoryItemRepository.save(item);
        log.info("Stock ajustado: menuItemId={} delta={} newQuantity={} unit={}",
                menuItemId, quantity, newQuantity, unit);
        return toResponse(saved);
    }

    private InventoryItemResponse toResponse(InventoryItem i) {
        return InventoryItemResponse.builder()
                .id(i.getId())
                .menuItemId(i.getMenuItemId())
                .menuItemName(i.getMenuItemName())
                .quantityAvailable(i.getQuantityAvailable())
                .quantityReserved(i.getQuantityReserved())
                .quantityTotal(i.getQuantityAvailable() + i.getQuantityReserved())
                .unit(i.getUnit())
                .lowStockThreshold(i.getLowStockThreshold())
                .lowStock(i.isLowStock())
                .updatedAt(i.getUpdatedAt())
                .build();
    }
}
