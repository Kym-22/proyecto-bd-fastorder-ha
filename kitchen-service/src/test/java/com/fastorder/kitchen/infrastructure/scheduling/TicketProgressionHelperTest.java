package com.fastorder.kitchen.infrastructure.scheduling;

import com.fastorder.kitchen.application.service.KitchenTicketSagaService;
import com.fastorder.kitchen.domain.model.KitchenTicket;
import com.fastorder.kitchen.domain.model.TicketStatus;
import com.fastorder.kitchen.domain.repository.KitchenTicketRepository;
import com.fastorder.kitchen.infrastructure.metrics.KitchenMetricsService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.Spy;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
@DisplayName("TicketProgressionHelper — lógica de avance automático de tickets")
class TicketProgressionHelperTest {

    @Mock  private KitchenTicketRepository  ticketRepository;
    @Mock  private KitchenTicketSagaService sagaService;
    @Spy   private KitchenMetricsService    metrics = new KitchenMetricsService(new SimpleMeterRegistry());

    @InjectMocks
    private TicketProgressionHelper helper;

    private UUID ticketId1;
    private UUID ticketId2;

    @BeforeEach
    void setUp() {
        ticketId1 = UUID.randomUUID();
        ticketId2 = UUID.randomUUID();
    }

    // ─── advanceInQueueBatch ──────────────────────────────────────────────────

    @Test
    @DisplayName("advanceInQueueBatch: avanza todos los tickets encontrados")
    void advanceInQueueBatch_withTickets_advancesAll() {
        List<KitchenTicket> inQueue = List.of(
                buildTicket(ticketId1, TicketStatus.IN_QUEUE),
                buildTicket(ticketId2, TicketStatus.IN_QUEUE));

        when(ticketRepository.findInQueueForUpdateSkipLocked(5)).thenReturn(inQueue);
        doNothing().when(sagaService).startPreparation(any());

        int advanced = helper.advanceInQueueBatch(5);

        assertThat(advanced).isEqualTo(2);
        verify(sagaService).startPreparation(ticketId1);
        verify(sagaService).startPreparation(ticketId2);
    }

    @Test
    @DisplayName("advanceInQueueBatch: cola vacía → retorna 0 sin llamar a sagaService")
    void advanceInQueueBatch_empty_returnsZero() {
        when(ticketRepository.findInQueueForUpdateSkipLocked(5)).thenReturn(List.of());

        int advanced = helper.advanceInQueueBatch(5);

        assertThat(advanced).isEqualTo(0);
        verify(sagaService, never()).startPreparation(any());
    }

    @Test
    @DisplayName("advanceInQueueBatch: IllegalStateException en un ticket → continúa con los demás")
    void advanceInQueueBatch_oneTicketFails_continuesWithOthers() {
        List<KitchenTicket> inQueue = List.of(
                buildTicket(ticketId1, TicketStatus.IN_QUEUE),
                buildTicket(ticketId2, TicketStatus.IN_QUEUE));

        when(ticketRepository.findInQueueForUpdateSkipLocked(5)).thenReturn(inQueue);
        doThrow(new IllegalStateException("transición inválida")).when(sagaService).startPreparation(ticketId1);
        doNothing().when(sagaService).startPreparation(ticketId2);

        // No debe lanzar excepción aunque el primer ticket falle
        assertThatCode(() -> helper.advanceInQueueBatch(5)).doesNotThrowAnyException();

        // ticketId2 sí fue procesado
        verify(sagaService).startPreparation(ticketId2);
    }

    // ─── completeReadyBatch ───────────────────────────────────────────────────

    @Test
    @DisplayName("completeReadyBatch: completa tickets que superaron el tiempo de preparación")
    void completeReadyBatch_readyTickets_completesAll() {
        KitchenTicket ticket = buildTicket(ticketId1, TicketStatus.IN_PROGRESS);
        ticket.setStartedAt(OffsetDateTime.now().minusMinutes(5));

        when(ticketRepository.findInProgressReadyToComplete(eq(10), any()))
                .thenReturn(List.of(ticket));
        doNothing().when(sagaService).completeTicket(ticketId1);

        int completed = helper.completeReadyBatch(10, Duration.ofMinutes(2));

        assertThat(completed).isEqualTo(1);
        verify(sagaService).completeTicket(ticketId1);
    }

    @Test
    @DisplayName("completeReadyBatch: ningún ticket listo → retorna 0")
    void completeReadyBatch_noReadyTickets_returnsZero() {
        when(ticketRepository.findInProgressReadyToComplete(anyInt(), any()))
                .thenReturn(List.of());

        int completed = helper.completeReadyBatch(10, Duration.ofMinutes(2));

        assertThat(completed).isEqualTo(0);
        verify(sagaService, never()).completeTicket(any());
    }

    @Test
    @DisplayName("completeReadyBatch: error en un ticket → continúa con los demás")
    void completeReadyBatch_oneTicketFails_continuesWithOthers() {
        KitchenTicket t1 = buildTicket(ticketId1, TicketStatus.IN_PROGRESS);
        KitchenTicket t2 = buildTicket(ticketId2, TicketStatus.IN_PROGRESS);

        when(ticketRepository.findInProgressReadyToComplete(anyInt(), any()))
                .thenReturn(List.of(t1, t2));
        doThrow(new IllegalStateException("ya completado")).when(sagaService).completeTicket(ticketId1);
        doNothing().when(sagaService).completeTicket(ticketId2);

        assertThatCode(() -> helper.completeReadyBatch(10, Duration.ofMinutes(2)))
                .doesNotThrowAnyException();

        verify(sagaService).completeTicket(ticketId2);
    }

    // ─── countByStatus ────────────────────────────────────────────────────────

    @Test
    @DisplayName("countByStatus delega al repositorio")
    void countByStatus_delegatesToRepository() {
        when(ticketRepository.countByStatus("IN_QUEUE")).thenReturn(7L);

        assertThat(helper.countByStatus("IN_QUEUE")).isEqualTo(7L);
    }

    // ─── Helper ───────────────────────────────────────────────────────────────

    private KitchenTicket buildTicket(UUID id, TicketStatus status) {
        return KitchenTicket.builder()
                .id(id)
                .orderId(UUID.randomUUID())
                .status(status)
                .priority(5)
                .version(0L)
                .build();
    }
}
