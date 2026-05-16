package com.fastorder.order.domain.model;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.math.BigDecimal;
import java.util.UUID;

import static org.assertj.core.api.Assertions.*;

@DisplayName("OrderStatus — máquina de estados")
class OrderStateMachineTest {

    // ─── Transiciones válidas ─────────────────────────────────────────────────

    @ParameterizedTest(name = "{0} → {1}")
    @CsvSource({
        "PENDING,        CONFIRMED",
        "PENDING,        CANCELLED",
        "CONFIRMED,      IN_PREPARATION",
        "CONFIRMED,      CANCELLING",
        "IN_PREPARATION, READY",
        "IN_PREPARATION, CANCELLING",
        "READY,          DELIVERED",
        "CANCELLING,     CANCELLED"
    })
    @DisplayName("canTransitionTo devuelve true para transiciones válidas")
    void validTransitions(OrderStatus from, OrderStatus to) {
        assertThat(from.canTransitionTo(to)).isTrue();
    }

    // ─── Transiciones inválidas ───────────────────────────────────────────────

    @ParameterizedTest(name = "{0} → {1} debe ser inválida")
    @CsvSource({
        "PENDING,        IN_PREPARATION",
        "PENDING,        READY",
        "PENDING,        DELIVERED",
        "PENDING,        CANCELLING",
        "CONFIRMED,      CANCELLED",
        "CONFIRMED,      PENDING",
        "IN_PREPARATION, CONFIRMED",
        "IN_PREPARATION, PENDING",
        "IN_PREPARATION, CANCELLED",
        "READY,          PENDING",
        "READY,          CANCELLED",
        "DELIVERED,      READY",
        "DELIVERED,      PENDING",
        "CANCELLED,      PENDING",
        "CANCELLED,      CONFIRMED",
        "CANCELLING,     PENDING"
    })
    @DisplayName("canTransitionTo devuelve false para transiciones inválidas")
    void invalidTransitions(OrderStatus from, OrderStatus to) {
        assertThat(from.canTransitionTo(to)).isFalse();
    }

    // ─── Order.transitionTo() ─────────────────────────────────────────────────

    @Test
    @DisplayName("transitionTo actualiza status para transición válida")
    void transitionTo_validTransition_updatesStatus() {
        Order order = buildOrder(OrderStatus.PENDING);

        order.transitionTo(OrderStatus.CONFIRMED);

        assertThat(order.getStatus()).isEqualTo(OrderStatus.CONFIRMED);
    }

    @Test
    @DisplayName("transitionTo lanza IllegalStateException para transición inválida")
    void transitionTo_invalidTransition_throwsIllegalStateException() {
        Order order = buildOrder(OrderStatus.PENDING);

        assertThatThrownBy(() -> order.transitionTo(OrderStatus.IN_PREPARATION))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("PENDING")
                .hasMessageContaining("IN_PREPARATION")
                .hasMessageContaining(order.getId().toString());
    }

    @Test
    @DisplayName("DELIVERED y CANCELLED son estados terminales sin transiciones posibles")
    void terminalStates_haveNoValidNextStates() {
        assertThat(OrderStatus.DELIVERED.validNextStates()).isEmpty();
        assertThat(OrderStatus.CANCELLED.validNextStates()).isEmpty();
    }

    @Test
    @DisplayName("secuencia completa de Saga happy path: PENDING→CONFIRMED→IN_PREPARATION→READY→DELIVERED")
    void fullSagaHappyPath() {
        Order order = buildOrder(OrderStatus.PENDING);

        order.transitionTo(OrderStatus.CONFIRMED);
        assertThat(order.getStatus()).isEqualTo(OrderStatus.CONFIRMED);

        order.transitionTo(OrderStatus.IN_PREPARATION);
        assertThat(order.getStatus()).isEqualTo(OrderStatus.IN_PREPARATION);

        order.transitionTo(OrderStatus.READY);
        assertThat(order.getStatus()).isEqualTo(OrderStatus.READY);

        order.transitionTo(OrderStatus.DELIVERED);
        assertThat(order.getStatus()).isEqualTo(OrderStatus.DELIVERED);
    }

    @Test
    @DisplayName("secuencia de cancelación: PENDING→CANCELLED")
    void cancellationPath_fromPending() {
        Order order = buildOrder(OrderStatus.PENDING);

        order.transitionTo(OrderStatus.CANCELLED);

        assertThat(order.getStatus()).isEqualTo(OrderStatus.CANCELLED);
    }

    @Test
    @DisplayName("secuencia de cancelación tardía: CONFIRMED→CANCELLING→CANCELLED")
    void cancellationPath_fromConfirmed() {
        Order order = buildOrder(OrderStatus.CONFIRMED);

        order.transitionTo(OrderStatus.CANCELLING);
        order.transitionTo(OrderStatus.CANCELLED);

        assertThat(order.getStatus()).isEqualTo(OrderStatus.CANCELLED);
    }

    // ─── Helper ───────────────────────────────────────────────────────────────

    private Order buildOrder(OrderStatus status) {
        return Order.builder()
                .id(UUID.randomUUID())
                .customerId(UUID.randomUUID())
                .status(status)
                .totalAmount(BigDecimal.valueOf(100))
                .currency("GTQ")
                .idempotencyKey(UUID.randomUUID().toString())
                .version(0L)
                .build();
    }
}
