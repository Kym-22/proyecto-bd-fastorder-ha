package com.fastorder.gateway.web;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.Map;

/**
 * Endpoint de fallback cuando un Circuit Breaker abre el circuito.
 * Retorna una respuesta 503 informativa en lugar de propagar el error del servicio caído.
 */
@RestController
public class FallbackController {

    @RequestMapping("/fallback")
    public ResponseEntity<Map<String, Object>> fallback() {
        return ResponseEntity
                .status(HttpStatus.SERVICE_UNAVAILABLE)
                .body(Map.of(
                        "timestamp", Instant.now().toString(),
                        "status", 503,
                        "error", "Service Temporarily Unavailable",
                        "message", "El servicio está temporalmente fuera de servicio. Por favor intente más tarde.",
                        "retryAfter", "30s"
                ));
    }
}
