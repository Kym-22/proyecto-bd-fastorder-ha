package com.fastorder.order.api.controller;

import com.fastorder.order.application.dto.request.CreateOrderRequest;
import com.fastorder.order.application.dto.response.OrderResponse;
import com.fastorder.order.application.service.OrderService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/orders")
@RequiredArgsConstructor
@Tag(name = "Orders", description = "Gestión del ciclo de vida de pedidos")
public class OrderController {

    private final OrderService orderService;

    /**
     * Crea un nuevo pedido.
     * El header Idempotency-Key previene duplicados si el cliente reintenta.
     * Retorna 202 Accepted porque el procesamiento es asíncrono (Saga).
     */
    @PostMapping
    @Operation(summary = "Crear pedido (idempotente)",
               description = "Requiere header Idempotency-Key (UUID). Retorna 202 — el procesamiento es asíncrono.")
    public ResponseEntity<OrderResponse> createOrder(
            @Parameter(description = "UUID único por request del cliente. Previene duplicados ante reintentos.")
            @RequestHeader(value = "Idempotency-Key", required = true) String idempotencyKey,
            @Valid @RequestBody CreateOrderRequest request) {

        OrderResponse response = orderService.createOrder(idempotencyKey, request);
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(response);
    }

    @GetMapping("/{id}")
    @Operation(summary = "Consultar estado de un pedido por ID")
    public ResponseEntity<OrderResponse> getOrder(@PathVariable UUID id) {
        return ResponseEntity.ok(orderService.findById(id));
    }

    @GetMapping("/customer/{customerId}")
    @Operation(summary = "Historial de pedidos de un cliente")
    public ResponseEntity<List<OrderResponse>> getOrdersByCustomer(@PathVariable UUID customerId) {
        return ResponseEntity.ok(orderService.findByCustomer(customerId));
    }
}
