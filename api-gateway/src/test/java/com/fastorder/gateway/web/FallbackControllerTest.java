package com.fastorder.gateway.web;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import java.util.Map;

import static org.assertj.core.api.Assertions.*;

@DisplayName("FallbackController — Unit Tests")
class FallbackControllerTest {

    private final FallbackController controller = new FallbackController();

    @Test
    @DisplayName("fallback devuelve HTTP 503")
    void fallback_devuelve503() {
        ResponseEntity<Map<String, Object>> response = controller.fallback();

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
    }

    @Test
    @DisplayName("body contiene campo 'status' con valor 503")
    void body_contieneStatus503() {
        Map<String, Object> body = controller.fallback().getBody();

        assertThat(body).isNotNull();
        assertThat(body.get("status")).isEqualTo(503);
    }

    @Test
    @DisplayName("body contiene campo 'message' con texto descriptivo")
    void body_contieneMensaje() {
        Map<String, Object> body = controller.fallback().getBody();

        assertThat(body).containsKey("message");
        assertThat(body.get("message").toString()).isNotBlank();
    }

    @Test
    @DisplayName("body contiene campos 'timestamp', 'error' y 'retryAfter'")
    void body_contieneTodasLasClaves() {
        Map<String, Object> body = controller.fallback().getBody();

        assertThat(body).containsKeys("timestamp", "error", "retryAfter", "status", "message");
    }

    @Test
    @DisplayName("retryAfter indica cuánto esperar antes de reintentar")
    void body_retryAfterPresente() {
        Map<String, Object> body = controller.fallback().getBody();

        assertThat(body.get("retryAfter").toString()).isNotBlank();
    }
}
