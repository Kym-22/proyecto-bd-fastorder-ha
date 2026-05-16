package com.fastorder.notification.api.controller;

import com.fastorder.notification.application.service.NotificationService;
import com.fastorder.notification.domain.model.Notification;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/notifications")
@RequiredArgsConstructor
@Tag(name = "Notifications", description = "Consulta de notificaciones enviadas a clientes")
public class NotificationController {

    private final NotificationService notificationService;

    @GetMapping("/order/{orderId}")
    @Operation(summary = "Notificaciones de un pedido")
    public ResponseEntity<List<Notification>> getByOrder(@PathVariable UUID orderId) {
        return ResponseEntity.ok(notificationService.findByOrderId(orderId));
    }

    @GetMapping("/customer/{customerId}")
    @Operation(summary = "Notificaciones de un cliente")
    public ResponseEntity<List<Notification>> getByCustomer(@PathVariable UUID customerId) {
        return ResponseEntity.ok(notificationService.findByCustomerId(customerId));
    }
}
