package com.fastorder.inventory.infrastructure.config;

import com.fastorder.inventory.domain.repository.OutboxEventRepository;
import com.fastorder.inventory.infrastructure.metrics.MetricsService;
import lombok.RequiredArgsConstructor;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.transaction.annotation.Transactional;

/**
 * Configuración de performance y tareas de soporte operacional.
 *
 * <h2>Gauge de outbox pendiente</h2>
 * Actualiza cada 30s el gauge {@code inventory_outbox_pending_count} con el
 * recuento real de eventos PENDING en la DB. Permite alertar en Grafana si
 * el relay scheduler se queda atrás (ej. RabbitMQ caído).
 *
 * <h2>Escalamiento horizontal — consideraciones</h2>
 * Con múltiples instancias del inventory-service:
 *
 * <h3>RabbitMQ — Competing Consumers</h3>
 * RabbitMQ distribuye mensajes entre todos los consumers de la misma queue.
 * Con 3 instancias y prefetchCount=3, cada instancia puede procesar hasta 3
 * mensajes simultáneamente = 9 mensajes en paralelo total.
 *
 * <h3>Redis Distributed Lock — compartido</h3>
 * Redisson conecta todas las instancias al mismo Redis. El lock de
 * "inventory:reserve:{menuItemId}" es global — solo UNA instancia puede
 * procesar un ítem dado a la vez, sin importar cuántas instancias existan.
 *
 * <h3>Outbox Relay — SELECT FOR UPDATE SKIP LOCKED</h3>
 * Cada instancia corre su OutboxRelayScheduler. Con SKIP LOCKED, dos instancias
 * nunca publican el mismo evento — cada una obtiene un subset disjunto del outbox.
 *
 * <h3>PostgreSQL — Optimistic Locking</h3>
 * El campo @Version es el árbitro final. Si dos instancias logran pasar el
 * lock Redis (ej. una tuvo un crash y la otra retomó), solo una puede commitar
 * el UPDATE — la otra recibe OptimisticLockException y es retryable.
 *
 * <h2>Kubernetes readiness vs liveness</h2>
 * Spring Boot Actuator expone automáticamente:
 *   /actuator/health/liveness  — la aplicación está viva
 *   /actuator/health/readiness — la aplicación puede recibir tráfico
 *
 * Durante el arranque, Flyway migrations y la conexión a Redis/RabbitMQ
 * se validan en el health check. Solo cuando todos están UP, la instancia
 * es marcada como "ready" por Kubernetes.
 */
@Configuration
@RequiredArgsConstructor
public class PerformanceConfig {

    private final OutboxEventRepository outboxEventRepository;
    private final MetricsService        metrics;

    /**
     * Actualiza el gauge de outbox pendiente cada 30 segundos.
     * No afecta el relay scheduler (que corre cada 200ms).
     */
    @Scheduled(fixedDelay = 30_000)
    @Transactional(readOnly = true)
    public void updateOutboxPendingGauge() {
        long count = outboxEventRepository.countByStatus("PENDING");
        metrics.setPendingOutboxCount(count);
    }
}
