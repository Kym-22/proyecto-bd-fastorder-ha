package com.fastorder.kitchen.domain.model;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.UUID;

import static org.assertj.core.api.Assertions.*;

@DisplayName("TicketStatus — máquina de estados del ticket de cocina")
class TicketStateMachineTest {

    // ─── Transiciones válidas ─────────────────────────────────────────────────

    @ParameterizedTest(name = "{0} → {1}")
    @CsvSource({
        "IN_QUEUE,    IN_PROGRESS",
        "IN_QUEUE,    REJECTED",
        "IN_PROGRESS, COMPLETED",
        "IN_PROGRESS, REJECTED"
    })
    @DisplayName("canTransitionTo devuelve true para transiciones válidas")
    void validTransitions(TicketStatus from, TicketStatus to) {
        assertThat(from.canTransitionTo(to)).isTrue();
    }

    // ─── Transiciones inválidas ───────────────────────────────────────────────

    @ParameterizedTest(name = "{0} → {1} debe ser inválida")
    @CsvSource({
        "IN_QUEUE,    COMPLETED",
        "IN_PROGRESS, IN_QUEUE",
        "COMPLETED,   IN_PROGRESS",
        "COMPLETED,   IN_QUEUE",
        "COMPLETED,   REJECTED",
        "REJECTED,    IN_QUEUE",
        "REJECTED,    IN_PROGRESS",
        "REJECTED,    COMPLETED"
    })
    @DisplayName("canTransitionTo devuelve false para transiciones inválidas")
    void invalidTransitions(TicketStatus from, TicketStatus to) {
        assertThat(from.canTransitionTo(to)).isFalse();
    }

    // ─── Estado terminal ──────────────────────────────────────────────────────

    @Test
    @DisplayName("COMPLETED y REJECTED son estados terminales")
    void terminalStates() {
        assertThat(TicketStatus.COMPLETED.isTerminal()).isTrue();
        assertThat(TicketStatus.REJECTED.isTerminal()).isTrue();
        assertThat(TicketStatus.IN_QUEUE.isTerminal()).isFalse();
        assertThat(TicketStatus.IN_PROGRESS.isTerminal()).isFalse();
    }

    // ─── KitchenTicket.transitionTo() ─────────────────────────────────────────

    @Test
    @DisplayName("transitionTo actualiza status para transición válida")
    void transitionTo_validTransition_updatesStatus() {
        KitchenTicket ticket = buildTicket(TicketStatus.IN_QUEUE);

        ticket.transitionTo(TicketStatus.IN_PROGRESS);

        assertThat(ticket.getStatus()).isEqualTo(TicketStatus.IN_PROGRESS);
    }

    @Test
    @DisplayName("transitionTo lanza IllegalStateException para transición inválida")
    void transitionTo_invalidTransition_throwsIllegalStateException() {
        KitchenTicket ticket = buildTicket(TicketStatus.IN_QUEUE);

        assertThatThrownBy(() -> ticket.transitionTo(TicketStatus.COMPLETED))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("IN_QUEUE")
                .hasMessageContaining("COMPLETED");
    }

    @Test
    @DisplayName("secuencia happy path completa: IN_QUEUE→IN_PROGRESS→COMPLETED")
    void fullHappyPath() {
        KitchenTicket ticket = buildTicket(TicketStatus.IN_QUEUE);

        ticket.transitionTo(TicketStatus.IN_PROGRESS);
        assertThat(ticket.getStatus()).isEqualTo(TicketStatus.IN_PROGRESS);

        ticket.transitionTo(TicketStatus.COMPLETED);
        assertThat(ticket.getStatus()).isEqualTo(TicketStatus.COMPLETED);
    }

    @Test
    @DisplayName("secuencia de rechazo desde IN_QUEUE: IN_QUEUE→REJECTED")
    void rejectionFromInQueue() {
        KitchenTicket ticket = buildTicket(TicketStatus.IN_QUEUE);

        ticket.transitionTo(TicketStatus.REJECTED);

        assertThat(ticket.getStatus()).isEqualTo(TicketStatus.REJECTED);
        assertThat(ticket.getStatus().isTerminal()).isTrue();
    }

    @Test
    @DisplayName("no se puede transicionar desde un estado terminal")
    void noTransitionFromTerminalState() {
        KitchenTicket completedTicket = buildTicket(TicketStatus.COMPLETED);
        KitchenTicket rejectedTicket  = buildTicket(TicketStatus.REJECTED);

        assertThatThrownBy(() -> completedTicket.transitionTo(TicketStatus.IN_PROGRESS))
                .isInstanceOf(IllegalStateException.class);

        assertThatThrownBy(() -> rejectedTicket.transitionTo(TicketStatus.IN_QUEUE))
                .isInstanceOf(IllegalStateException.class);
    }

    // ─── Helper ───────────────────────────────────────────────────────────────

    private KitchenTicket buildTicket(TicketStatus status) {
        return KitchenTicket.builder()
                .id(UUID.randomUUID())
                .orderId(UUID.randomUUID())
                .status(status)
                .priority(5)
                .version(0L)
                .build();
    }
}
