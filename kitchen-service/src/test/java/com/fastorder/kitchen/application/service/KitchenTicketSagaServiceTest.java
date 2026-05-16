package com.fastorder.kitchen.application.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.fastorder.kitchen.application.event.OrderConfirmedEvent;
import com.fastorder.kitchen.application.service.KitchenTicketSagaService.ProcessingResult;
import com.fastorder.kitchen.domain.exception.KitchenTicketNotFoundException;
import com.fastorder.kitchen.domain.model.KitchenTicket;
import com.fastorder.kitchen.domain.model.OutboxEvent;
import com.fastorder.kitchen.domain.model.TicketStatus;
import com.fastorder.kitchen.domain.repository.KitchenTicketRepository;
import com.fastorder.kitchen.domain.repository.OutboxEventRepository;
import com.fastorder.kitchen.infrastructure.metrics.KitchenMetricsService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.Spy;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
@DisplayName("KitchenTicketSagaService — operaciones transaccionales de la Saga")
class KitchenTicketSagaServiceTest {

    @Mock  private KitchenTicketRepository  ticketRepository;
    @Mock  private OutboxEventRepository    outboxEventRepository;
    @Spy   private KitchenMetricsService    metrics = new KitchenMetricsService(new SimpleMeterRegistry());
    @Spy   private ObjectMapper             objectMapper = new ObjectMapper()
                                                               .registerModule(new JavaTimeModule());

    @InjectMocks
    private KitchenTicketSagaService sagaService;

    private UUID orderId;
    private UUID ticketId;

    @BeforeEach
    void setUp() {
        orderId  = UUID.randomUUID();
        ticketId = UUID.randomUUID();
    }

    // ─── createTicketIfNotExists ──────────────────────────────────────────────

    @Test
    @DisplayName("createTicketIfNotExists: orden nueva → crea ticket + items + outbox KITCHEN_TICKET_CREATED")
    void createTicket_newOrder_createsTicketAndOutbox() {
        when(ticketRepository.existsByOrderId(orderId)).thenReturn(false);
        when(ticketRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));
        when(outboxEventRepository.save(any())).thenReturn(null);

        OrderConfirmedEvent event = buildOrderConfirmedEvent(orderId);

        ProcessingResult result = sagaService.createTicketIfNotExists(event);

        assertThat(result).isEqualTo(ProcessingResult.SUCCESS);

        ArgumentCaptor<KitchenTicket> ticketCaptor = ArgumentCaptor.forClass(KitchenTicket.class);
        verify(ticketRepository).save(ticketCaptor.capture());
        KitchenTicket saved = ticketCaptor.getValue();
        assertThat(saved.getOrderId()).isEqualTo(orderId);
        assertThat(saved.getStatus()).isEqualTo(TicketStatus.IN_QUEUE);
        assertThat(saved.getCorrelationId()).isEqualTo("corr-test");
        assertThat(saved.getItems()).hasSize(2);

        ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxEventRepository).save(outboxCaptor.capture());
        OutboxEvent outbox = outboxCaptor.getValue();
        assertThat(outbox.getEventType()).isEqualTo("KITCHEN_TICKET_CREATED");
        assertThat(outbox.getRoutingKey()).isEqualTo("kitchen.ticket.created");
        assertThat(outbox.getPayload()).contains("ticketId");
        assertThat(outbox.getPayload()).contains("orderId");

        verify(metrics).incrementTicketsCreated();
    }

    @Test
    @DisplayName("createTicketIfNotExists: ticket ya existe → ALREADY_PROCESSED sin writes")
    void createTicket_alreadyExists_returnsAlreadyProcessed() {
        when(ticketRepository.existsByOrderId(orderId)).thenReturn(true);

        ProcessingResult result = sagaService.createTicketIfNotExists(
                buildOrderConfirmedEvent(orderId));

        assertThat(result).isEqualTo(ProcessingResult.ALREADY_PROCESSED);
        verify(ticketRepository, never()).save(any());
        verify(outboxEventRepository, never()).save(any());
    }

    // ─── startPreparation ─────────────────────────────────────────────────────

    @Test
    @DisplayName("startPreparation: IN_QUEUE → IN_PROGRESS")
    void startPreparation_inQueueTicket_transitions() {
        KitchenTicket ticket = buildTicket(ticketId, TicketStatus.IN_QUEUE);
        when(ticketRepository.findById(ticketId)).thenReturn(Optional.of(ticket));
        when(ticketRepository.save(any())).thenReturn(ticket);

        sagaService.startPreparation(ticketId);

        assertThat(ticket.getStatus()).isEqualTo(TicketStatus.IN_PROGRESS);
        assertThat(ticket.getStartedAt()).isNotNull();
        verify(metrics).incrementTicketsStarted();
    }

    @Test
    @DisplayName("startPreparation: ticket no encontrado → KitchenTicketNotFoundException")
    void startPreparation_notFound_throws() {
        when(ticketRepository.findById(ticketId)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> sagaService.startPreparation(ticketId))
                .isInstanceOf(KitchenTicketNotFoundException.class)
                .hasMessageContaining(ticketId.toString());
    }

    @Test
    @DisplayName("startPreparation: ticket en COMPLETED → IllegalStateException (terminal)")
    void startPreparation_completedTicket_throwsIllegalState() {
        KitchenTicket ticket = buildTicket(ticketId, TicketStatus.COMPLETED);
        when(ticketRepository.findById(ticketId)).thenReturn(Optional.of(ticket));

        assertThatThrownBy(() -> sagaService.startPreparation(ticketId))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("COMPLETED");
    }

    // ─── completeTicket ───────────────────────────────────────────────────────

    @Test
    @DisplayName("completeTicket: IN_PROGRESS → COMPLETED + escribe outbox ORDER_READY")
    void completeTicket_inProgress_completesAndWritesOrderReady() {
        KitchenTicket ticket = buildTicket(ticketId, TicketStatus.IN_PROGRESS);
        ticket.setCorrelationId("corr-complete");
        when(ticketRepository.findById(ticketId)).thenReturn(Optional.of(ticket));
        when(ticketRepository.save(any())).thenReturn(ticket);
        when(outboxEventRepository.save(any())).thenReturn(null);

        sagaService.completeTicket(ticketId);

        assertThat(ticket.getStatus()).isEqualTo(TicketStatus.COMPLETED);
        assertThat(ticket.getCompletedAt()).isNotNull();

        ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxEventRepository).save(outboxCaptor.capture());
        OutboxEvent outbox = outboxCaptor.getValue();
        assertThat(outbox.getEventType()).isEqualTo("ORDER_READY");
        assertThat(outbox.getRoutingKey()).isEqualTo("order.ready");
        assertThat(outbox.getPayload()).contains("orderId");
        assertThat(outbox.getPayload()).contains("ticketId");
        assertThat(outbox.getPayload()).contains("corr-complete");

        verify(metrics).incrementTicketsCompleted();
    }

    @Test
    @DisplayName("completeTicket: IN_QUEUE → IllegalStateException (no puede saltar IN_PROGRESS)")
    void completeTicket_inQueue_throwsIllegalState() {
        KitchenTicket ticket = buildTicket(ticketId, TicketStatus.IN_QUEUE);
        when(ticketRepository.findById(ticketId)).thenReturn(Optional.of(ticket));

        assertThatThrownBy(() -> sagaService.completeTicket(ticketId))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("IN_QUEUE")
                .hasMessageContaining("COMPLETED");
    }

    // ─── rejectTicket ──────────────────────────────────────────────────────────

    @Test
    @DisplayName("rejectTicket: escribe KITCHEN_REJECTED al outbox")
    void rejectTicket_writesRejectedOutbox() {
        KitchenTicket ticket = buildTicket(ticketId, TicketStatus.IN_QUEUE);
        ticket.setCorrelationId("corr-reject");
        when(ticketRepository.findById(ticketId)).thenReturn(Optional.of(ticket));
        when(ticketRepository.save(any())).thenReturn(ticket);
        when(outboxEventRepository.save(any())).thenReturn(null);

        sagaService.rejectTicket(ticketId, "Sin ingredientes");

        assertThat(ticket.getStatus()).isEqualTo(TicketStatus.REJECTED);

        ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxEventRepository).save(outboxCaptor.capture());
        assertThat(outboxCaptor.getValue().getEventType()).isEqualTo("KITCHEN_REJECTED");
        assertThat(outboxCaptor.getValue().getPayload()).contains("Sin ingredientes");
        verify(metrics).incrementTicketsRejected();
    }

    // ─── ticketExistsForOrder ─────────────────────────────────────────────────

    @Test
    @DisplayName("ticketExistsForOrder: devuelve true cuando existe el ticket")
    void ticketExists_returnsTrue() {
        when(ticketRepository.existsByOrderId(orderId)).thenReturn(true);
        assertThat(sagaService.ticketExistsForOrder(orderId)).isTrue();
    }

    @Test
    @DisplayName("ticketExistsForOrder: devuelve false cuando no existe")
    void ticketExists_returnsFalse() {
        when(ticketRepository.existsByOrderId(orderId)).thenReturn(false);
        assertThat(sagaService.ticketExistsForOrder(orderId)).isFalse();
    }

    // ─── Helpers ──────────────────────────────────────────────────────────────

    private OrderConfirmedEvent buildOrderConfirmedEvent(UUID orderId) {
        return OrderConfirmedEvent.builder()
                .eventId(UUID.randomUUID())
                .orderId(orderId)
                .customerId(UUID.randomUUID())
                .totalAmount(BigDecimal.valueOf(150))
                .currency("GTQ")
                .correlationId("corr-test")
                .occurredAt(OffsetDateTime.now())
                .items(List.of(
                        OrderConfirmedEvent.OrderItemDto.builder()
                                .menuItemId(UUID.randomUUID())
                                .menuItemName("Hamburguesa")
                                .quantity(2)
                                .unitPrice(BigDecimal.valueOf(45))
                                .build(),
                        OrderConfirmedEvent.OrderItemDto.builder()
                                .menuItemId(UUID.randomUUID())
                                .menuItemName("Refresco")
                                .quantity(2)
                                .unitPrice(BigDecimal.valueOf(15))
                                .build()))
                .build();
    }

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
