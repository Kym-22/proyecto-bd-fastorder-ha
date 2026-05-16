package com.fastorder.inventory.api.controller;

import com.fastorder.inventory.application.dto.response.InventoryItemResponse;
import com.fastorder.inventory.application.service.InventoryService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/inventory")
@RequiredArgsConstructor
@Tag(name = "Inventory", description = "Gestión de inventario — solo acceso ADMIN")
public class InventoryController {

    private final InventoryService inventoryService;

    @GetMapping
    @Operation(summary = "Listar todo el inventario")
    public ResponseEntity<List<InventoryItemResponse>> findAll() {
        return ResponseEntity.ok(inventoryService.findAll());
    }

    @GetMapping("/menu-item/{menuItemId}")
    @Operation(summary = "Consultar stock de un plato específico")
    public ResponseEntity<InventoryItemResponse> findByMenuItemId(@PathVariable UUID menuItemId) {
        return ResponseEntity.ok(inventoryService.findByMenuItemId(menuItemId));
    }

    @GetMapping("/low-stock")
    @Operation(summary = "Listar ítems con stock bajo")
    public ResponseEntity<List<InventoryItemResponse>> findLowStock() {
        return ResponseEntity.ok(inventoryService.findLowStock());
    }

    @PatchMapping("/menu-item/{menuItemId}/adjust")
    @Operation(summary = "Ajustar stock (reposición o corrección manual)")
    public ResponseEntity<InventoryItemResponse> adjustStock(
            @PathVariable UUID menuItemId,
            @RequestParam int quantity,
            @RequestParam(defaultValue = "UNIT") String unit) {
        return ResponseEntity.ok(inventoryService.adjustStock(menuItemId, quantity, unit));
    }
}
