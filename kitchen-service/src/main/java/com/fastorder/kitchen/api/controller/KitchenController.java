package com.fastorder.kitchen.api.controller;

import com.fastorder.kitchen.application.dto.response.KitchenTicketResponse;
import com.fastorder.kitchen.application.service.KitchenService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/kitchen")
@RequiredArgsConstructor
@Tag(name = "Kitchen", description = "Dashboard de cocina para el personal del restaurante")
public class KitchenController {

    private final KitchenService kitchenService;

    // ─── Consultas ────────────────────────────────────────────────────────────

    @GetMapping("/queue")
    @Operation(summary = "Cola de tickets pendientes ordenada por prioridad y tiempo de llegada")
    public ResponseEntity<List<KitchenTicketResponse>> getQueue() {
        return ResponseEntity.ok(kitchenService.findQueue());
    }

    @GetMapping("/in-progress")
    @Operation(summary = "Tickets en preparación actualmente")
    public ResponseEntity<List<KitchenTicketResponse>> getInProgress() {
        return ResponseEntity.ok(kitchenService.findInProgress());
    }

    @GetMapping("/order/{orderId}")
    @Operation(summary = "Ticket de cocina de un pedido específico")
    public ResponseEntity<KitchenTicketResponse> getByOrderId(
            @PathVariable UUID orderId) {
        return ResponseEntity.ok(kitchenService.findByOrderId(orderId));
    }

    @GetMapping("/{ticketId}")
    @Operation(summary = "Ticket de cocina por su ID interno")
    public ResponseEntity<KitchenTicketResponse> getById(
            @PathVariable UUID ticketId) {
        return ResponseEntity.ok(kitchenService.findById(ticketId));
    }

    // ─── Acciones manuales del staff ──────────────────────────────────────────

    @PatchMapping("/{ticketId}/start")
    @Operation(summary = "El staff inicia manualmente la preparación (IN_QUEUE → IN_PROGRESS)")
    public ResponseEntity<KitchenTicketResponse> startTicket(
            @PathVariable UUID ticketId) {
        return ResponseEntity.ok(kitchenService.markInProgress(ticketId));
    }

    @PatchMapping("/{ticketId}/complete")
    @Operation(summary = "El staff completa manualmente el ticket (IN_PROGRESS → COMPLETED). " +
                          "Emite order.ready al outbox para cerrar la Saga.")
    public ResponseEntity<KitchenTicketResponse> completeTicket(
            @PathVariable UUID ticketId) {
        return ResponseEntity.ok(kitchenService.markCompleted(ticketId));
    }

    @PatchMapping("/{ticketId}/reject")
    @Operation(summary = "El staff rechaza el ticket (→ REJECTED). Emite kitchen.rejected.")
    public ResponseEntity<KitchenTicketResponse> rejectTicket(
            @PathVariable UUID ticketId,
            @RequestParam(defaultValue = "Rechazado por cocina")
            @Parameter(description = "Motivo del rechazo para notificación al cliente")
            String reason) {
        return ResponseEntity.ok(kitchenService.rejectTicket(ticketId, reason));
    }
}
