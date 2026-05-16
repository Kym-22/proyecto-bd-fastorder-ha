package com.fastorder.gateway.filter;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.core.Ordered;
import org.springframework.http.HttpHeaders;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import reactor.core.publisher.Mono;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@DisplayName("CorrelationIdFilter — Unit Tests")
class CorrelationIdFilterTest {

    private CorrelationIdFilter filter;
    private GatewayFilterChain chain;

    @BeforeEach
    void setUp() {
        filter = new CorrelationIdFilter();
        chain  = mock(GatewayFilterChain.class);
        when(chain.filter(any())).thenReturn(Mono.empty());
    }

    @Test
    @DisplayName("request sin X-Correlation-Id genera uno nuevo (UUID válido)")
    void sinCorrelationId_generaUno() {
        MockServerHttpRequest request = MockServerHttpRequest.get("/api/v1/menu").build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        filter.filter(exchange, chain).block();

        HttpHeaders responseHeaders = exchange.getResponse().getHeaders();
        String correlationId = responseHeaders.getFirst(CorrelationIdFilter.CORRELATION_ID_HEADER);

        assertThat(correlationId).isNotNull().isNotBlank();
        assertThatCode(() -> java.util.UUID.fromString(correlationId))
                .as("debe ser un UUID válido")
                .doesNotThrowAnyException();
    }

    @Test
    @DisplayName("request con X-Correlation-Id existente lo preserva")
    void conCorrelationId_loPreserva() {
        String existingId = "mi-correlation-id-123";
        MockServerHttpRequest request = MockServerHttpRequest.get("/api/v1/orders")
                .header(CorrelationIdFilter.CORRELATION_ID_HEADER, existingId)
                .build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        filter.filter(exchange, chain).block();

        String correlationId = exchange.getResponse().getHeaders()
                .getFirst(CorrelationIdFilter.CORRELATION_ID_HEADER);

        assertThat(correlationId).isEqualTo(existingId);
    }

    @Test
    @DisplayName("siempre agrega X-Request-Id como UUID único")
    void siempreAgregaRequestId() {
        MockServerHttpRequest request = MockServerHttpRequest.get("/api/v1/menu").build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        filter.filter(exchange, chain).block();

        String requestId = exchange.getResponse().getHeaders()
                .getFirst(CorrelationIdFilter.REQUEST_ID_HEADER);

        assertThat(requestId).isNotNull().isNotBlank();
        assertThatCode(() -> java.util.UUID.fromString(requestId))
                .doesNotThrowAnyException();
    }

    @Test
    @DisplayName("dos requests generan X-Request-Id distintos")
    void dosRequests_requestIdsDistintos() {
        MockServerWebExchange exchange1 = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/v1/menu").build());
        MockServerWebExchange exchange2 = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/v1/menu").build());

        filter.filter(exchange1, chain).block();
        filter.filter(exchange2, chain).block();

        String id1 = exchange1.getResponse().getHeaders().getFirst(CorrelationIdFilter.REQUEST_ID_HEADER);
        String id2 = exchange2.getResponse().getHeaders().getFirst(CorrelationIdFilter.REQUEST_ID_HEADER);

        assertThat(id1).isNotEqualTo(id2);
    }

    @Test
    @DisplayName("X-Correlation-Id vacío se reemplaza por UUID generado")
    void correlationIdVacio_reemplazado() {
        MockServerHttpRequest request = MockServerHttpRequest.get("/api/v1/orders")
                .header(CorrelationIdFilter.CORRELATION_ID_HEADER, "   ")
                .build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        filter.filter(exchange, chain).block();

        String correlationId = exchange.getResponse().getHeaders()
                .getFirst(CorrelationIdFilter.CORRELATION_ID_HEADER);

        assertThat(correlationId).isNotBlank();
        assertThat(correlationId).isNotEqualTo("   ");
    }

    @Test
    @DisplayName("orden del filtro es HIGHEST_PRECEDENCE")
    void orden_esMasAlto() {
        assertThat(filter.getOrder()).isEqualTo(Ordered.HIGHEST_PRECEDENCE);
    }

    @Test
    @DisplayName("chain.filter es invocado exactamente una vez")
    void chainFilter_invocadoUnaVez() {
        MockServerWebExchange exchange = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/v1/menu").build());

        filter.filter(exchange, chain).block();

        verify(chain, times(1)).filter(any());
    }
}
