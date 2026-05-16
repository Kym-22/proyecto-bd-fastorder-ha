package com.fastorder.inventory.api.exception;

import com.fastorder.inventory.domain.exception.InventoryNotFoundException;
import com.fastorder.inventory.domain.exception.RetryableInventoryException;
import com.fastorder.inventory.infrastructure.lock.LockTimeoutException;
import jakarta.persistence.EntityNotFoundException;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.net.URI;
import java.time.Instant;

@RestControllerAdvice
@Slf4j
public class GlobalExceptionHandler {

    @ExceptionHandler({EntityNotFoundException.class, InventoryNotFoundException.class})
    public ProblemDetail handleNotFound(RuntimeException ex) {
        ProblemDetail pd = ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, ex.getMessage());
        pd.setType(URI.create("https://fastorder.com/errors/not-found"));
        pd.setTitle("Recurso no encontrado");
        pd.setProperty("timestamp", Instant.now());
        return pd;
    }

    @ExceptionHandler({RetryableInventoryException.class, LockTimeoutException.class})
    public ProblemDetail handleServiceUnavailable(RuntimeException ex) {
        ProblemDetail pd = ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE,
                "Servicio temporalmente no disponible. Reintente en unos segundos.");
        pd.setType(URI.create("https://fastorder.com/errors/service-unavailable"));
        pd.setTitle("Servicio no disponible");
        pd.setProperty("timestamp", Instant.now());
        return pd;
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ProblemDetail handleBadRequest(IllegalArgumentException ex) {
        ProblemDetail pd = ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, ex.getMessage());
        pd.setType(URI.create("https://fastorder.com/errors/bad-request"));
        pd.setTitle("Solicitud inválida");
        pd.setProperty("timestamp", Instant.now());
        return pd;
    }

    @ExceptionHandler(Exception.class)
    public ProblemDetail handleGeneric(Exception ex) {
        log.error("Error inesperado en inventory-service", ex);
        ProblemDetail pd = ProblemDetail.forStatusAndDetail(HttpStatus.INTERNAL_SERVER_ERROR,
                "Error interno. Por favor contacte soporte.");
        pd.setType(URI.create("https://fastorder.com/errors/internal"));
        pd.setTitle("Error interno");
        pd.setProperty("timestamp", Instant.now());
        return pd;
    }
}
