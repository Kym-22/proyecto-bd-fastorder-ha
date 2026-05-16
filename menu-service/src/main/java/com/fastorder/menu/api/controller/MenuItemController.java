package com.fastorder.menu.api.controller;

import com.fastorder.menu.application.dto.request.CreateMenuItemRequest;
import com.fastorder.menu.application.dto.response.MenuItemResponse;
import com.fastorder.menu.application.service.MenuItemService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/menu")
@RequiredArgsConstructor
@Tag(name = "Menu Items", description = "Gestión de platos del menú")
public class MenuItemController {

    private final MenuItemService menuItemService;

    @GetMapping
    @Operation(summary = "Obtener menú activo completo (cacheado en Redis)")
    public ResponseEntity<List<MenuItemResponse>> getActiveMenu() {
        return ResponseEntity.ok(menuItemService.findAllActive());
    }

    @GetMapping("/{id}")
    @Operation(summary = "Obtener plato por ID")
    public ResponseEntity<MenuItemResponse> getById(@PathVariable UUID id) {
        return ResponseEntity.ok(menuItemService.findById(id));
    }

    @GetMapping("/category/{categoryId}")
    @Operation(summary = "Obtener platos activos por categoría (cacheado)")
    public ResponseEntity<List<MenuItemResponse>> getByCategory(@PathVariable UUID categoryId) {
        return ResponseEntity.ok(menuItemService.findByCategory(categoryId));
    }

    @PostMapping
    @Operation(summary = "Crear nuevo plato (invalida cache)")
    public ResponseEntity<MenuItemResponse> create(@Valid @RequestBody CreateMenuItemRequest request) {
        return ResponseEntity.status(HttpStatus.CREATED).body(menuItemService.create(request));
    }

    @DeleteMapping("/{id}")
    @Operation(summary = "Desactivar plato (soft delete + invalida cache)")
    public ResponseEntity<Void> deactivate(@PathVariable UUID id) {
        menuItemService.deactivate(id);
        return ResponseEntity.noContent().build();
    }
}
