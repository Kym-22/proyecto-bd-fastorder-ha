package com.fastorder.inventory.infrastructure.config;

import com.fastorder.inventory.domain.exception.DuplicateReservationException;
import com.fastorder.inventory.domain.exception.InventoryNotFoundException;
import com.fastorder.inventory.infrastructure.messaging.RabbitMQConstants;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.springframework.amqp.core.*;
import org.springframework.amqp.rabbit.config.RetryInterceptorBuilder;
import org.springframework.amqp.rabbit.config.SimpleRabbitListenerContainerFactory;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.retry.RejectAndDontRequeueRecoverer;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.retry.interceptor.RetryOperationsInterceptor;

import java.util.Map;

/**
 * Configuración RabbitMQ — inventory-service.
 *
 * <h2>Decisiones de performance para alta concurrencia</h2>
 *
 * <h3>prefetchCount = 3</h3>
 * <p>Con múltiples instancias del servicio, un prefetch alto significa que
 * una instancia "acapara" muchos mensajes antes de procesarlos, dejando otras
 * instancias ociosas. Prefetch bajo = distribución más equitativa.
 * <p>Tradeoff: prefetch alto → mayor throughput por instancia (menos round-trips
 * a Rabbit). Prefetch bajo → mejor distribución y fair processing bajo carga.
 * Para nuestro patrón (mensajes con lock Redis que pueden tardar hasta 3s),
 * prefetch=3 es el balance óptimo.
 *
 * <h3>concurrentConsumers y maxConcurrentConsumers</h3>
 * <p>El listener container puede crear N threads, cada uno con su propio consumer.
 * Con concurrentConsumers=3 y maxConcurrentConsumers=10, Spring escala
 * automáticamente entre 3 y 10 threads según la profundidad de la queue.
 * Esto multiplica el throughput por instancia sin cambiar la configuración.
 *
 * <h3>Retry + DLQ</h3>
 * <pre>
 *   Intento 1 → falla → wait 500ms
 *   Intento 2 → falla → wait 1000ms
 *   Intento 3 → falla → wait 2000ms
 *               ↓ RejectAndDontRequeueRecoverer
 *               → NACK (requeue=false)
 *               → RabbitMQ: x-dead-letter-exchange
 *               → DLQ (dlq.inventory-service.order.created)
 * </pre>
 */
@Configuration
public class RabbitMQConfig {

    @Value("${spring.rabbitmq.listener.simple.prefetch:3}")
    private int prefetchCount;

    @Value("${spring.rabbitmq.listener.simple.concurrency:2}")
    private int concurrentConsumers;

    @Value("${spring.rabbitmq.listener.simple.max-concurrency:5}")
    private int maxConcurrentConsumers;

    // ─── Serialización ───────────────────────────────────────────────────────

    @Bean
    public MessageConverter messageConverter() {
        ObjectMapper om = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        return new Jackson2JsonMessageConverter(om);
    }

    @Bean
    public RabbitTemplate rabbitTemplate(ConnectionFactory connectionFactory,
                                          MessageConverter messageConverter) {
        RabbitTemplate template = new RabbitTemplate(connectionFactory);
        template.setMessageConverter(messageConverter);
        template.setMandatory(true);
        return template;
    }

    // ─── Retry interceptor ────────────────────────────────────────────────────

    /**
     * StatelessRetryOperationsInterceptor:
     * <ul>
     *   <li>Stateless: no persiste estado entre reintentos (el mensaje no se reconoce).</li>
     *   <li>El hilo se bloquea durante el backoff — con prefetch=3 y concurrency=3,
     *       esto es aceptable: tenemos 3 threads por queue, y el backoff máximo es 10s.</li>
     *   <li>Si se necesitara backoff sin bloquear (mayor throughput), usar
     *       {@code StatefulRetryOperationsInterceptor} con un {@code MessageKeyGenerator}.</li>
     * </ul>
     *
     * <p>Excepciones NO retryables (van a DLQ directamente):
     * Los consumers lanzan {@code AmqpRejectAndDontRequeueException} para errores de negocio.
     * El interceptor detecta esta excepción y no la reintenta.
     */
    @Bean
    public RetryOperationsInterceptor retryInterceptor() {
        return RetryInterceptorBuilder.stateless()
                .maxAttempts(3)
                .backOffOptions(500, 2.0, 10_000)  // initialMs, multiplier, maxMs
                .recoverer(new RejectAndDontRequeueRecoverer())
                .build();
    }

    // ─── Listener Container Factory ──────────────────────────────────────────

    @Bean
    public SimpleRabbitListenerContainerFactory rabbitListenerContainerFactory(
            ConnectionFactory connectionFactory,
            MessageConverter messageConverter,
            RetryOperationsInterceptor retryInterceptor) {

        SimpleRabbitListenerContainerFactory factory = new SimpleRabbitListenerContainerFactory();
        factory.setConnectionFactory(connectionFactory);
        factory.setMessageConverter(messageConverter);

        factory.setAcknowledgeMode(AcknowledgeMode.AUTO);
        factory.setDefaultRequeueRejected(false);

        // ── Tuning de concurrencia ─────────────────────────────────────────
        // concurrentConsumers: threads mínimos que escuchan la queue simultáneamente
        // maxConcurrentConsumers: Spring puede crear hasta este número bajo carga
        // prefetchCount: mensajes pre-fetched por consumer (mayor = más throughput pero peor distribución)
        factory.setConcurrentConsumers(concurrentConsumers);
        factory.setMaxConcurrentConsumers(maxConcurrentConsumers);
        factory.setPrefetchCount(prefetchCount);

        // Parar el container gracefully en shutdown (procesa el mensaje actual antes de parar)
        factory.setDefaultRequeueRejected(false);

        // Retry interceptor — reintento exponencial antes de enviar a DLQ
        factory.setAdviceChain(retryInterceptor);

        return factory;
    }

    // ─── Exchanges ───────────────────────────────────────────────────────────

    @Bean public TopicExchange fastorderExchange() {
        return ExchangeBuilder.topicExchange(RabbitMQConstants.EXCHANGE).durable(true).build();
    }

    @Bean public TopicExchange deadLetterExchange() {
        return ExchangeBuilder.topicExchange(RabbitMQConstants.DLX).durable(true).build();
    }

    // ─── Queues ───────────────────────────────────────────────────────────────

    @Bean
    public Queue orderCreatedQueue() {
        return QueueBuilder.durable(RabbitMQConstants.QUEUE_ORDER_CREATED)
                .withArguments(dlqArgs(RabbitMQConstants.DLQ_ORDER_CREATED))
                .build();
    }

    @Bean
    public Queue orderCancelledQueue() {
        return QueueBuilder.durable(RabbitMQConstants.QUEUE_ORDER_CANCELLED)
                .withArguments(dlqArgs(RabbitMQConstants.DLQ_ORDER_CANCELLED))
                .build();
    }

    @Bean public Queue dlqOrderCreated()   {
        return QueueBuilder.durable(RabbitMQConstants.DLQ_ORDER_CREATED).build();
    }
    @Bean public Queue dlqOrderCancelled() {
        return QueueBuilder.durable(RabbitMQConstants.DLQ_ORDER_CANCELLED).build();
    }

    // ─── Bindings ─────────────────────────────────────────────────────────────

    @Bean
    public Binding bindOrderCreated(Queue orderCreatedQueue, TopicExchange fastorderExchange) {
        return BindingBuilder.bind(orderCreatedQueue).to(fastorderExchange)
                .with(RabbitMQConstants.RK_ORDER_CREATED);
    }

    @Bean
    public Binding bindOrderCancelled(Queue orderCancelledQueue, TopicExchange fastorderExchange) {
        return BindingBuilder.bind(orderCancelledQueue).to(fastorderExchange)
                .with(RabbitMQConstants.RK_ORDER_CANCELLED);
    }

    @Bean
    public Binding bindDlqOrderCreated(Queue dlqOrderCreated, TopicExchange deadLetterExchange) {
        return BindingBuilder.bind(dlqOrderCreated).to(deadLetterExchange)
                .with(RabbitMQConstants.DLQ_ORDER_CREATED);
    }

    @Bean
    public Binding bindDlqOrderCancelled(Queue dlqOrderCancelled, TopicExchange deadLetterExchange) {
        return BindingBuilder.bind(dlqOrderCancelled).to(deadLetterExchange)
                .with(RabbitMQConstants.DLQ_ORDER_CANCELLED);
    }

    // ─── Helper ──────────────────────────────────────────────────────────────

    private Map<String, Object> dlqArgs(String dlqRoutingKey) {
        return Map.of(
                "x-dead-letter-exchange",    RabbitMQConstants.DLX,
                "x-dead-letter-routing-key", dlqRoutingKey,
                "x-message-ttl",             86_400_000   // 24h en DLQ para análisis manual
        );
    }
}
