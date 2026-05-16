package com.fastorder.order.infrastructure.config;

import com.fastorder.order.infrastructure.messaging.RabbitMQConstants;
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
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.retry.interceptor.RetryOperationsInterceptor;
import org.springframework.retry.policy.SimpleRetryPolicy;
import org.springframework.retry.support.RetryTemplate;

import java.util.Map;

/**
 * Configuración de RabbitMQ para order-service.
 *
 * <h2>Topología</h2>
 * <pre>
 *   fastorder.events (topic exchange)
 *       ├── stock.reserved         → order-service.stock.reserved      → [DLQ]
 *       ├── stock.insufficient     → order-service.stock.insufficient   → [DLQ]
 *       ├── kitchen.ticket.created → order-service.kitchen.ticket.created → [DLQ]
 *       └── order.ready            → order-service.order.ready          → [DLQ]
 *
 *   fastorder.dlx (topic exchange — Dead Letter Exchange)
 *       ├── dlq.order-service.stock.reserved
 *       ├── dlq.order-service.stock.insufficient
 *       ├── dlq.order-service.kitchen.ticket.created
 *       └── dlq.order-service.order.ready
 * </pre>
 *
 * <h2>Retry interceptor (lado consumer, client-side)</h2>
 * <pre>
 *   Intento 1  → falla con RetryableOrderException
 *   espera 500ms
 *   Intento 2  → falla
 *   espera 1000ms
 *   Intento 3  → falla
 *   RejectAndDontRequeueRecoverer → NACK → DLQ (via x-dead-letter-exchange)
 * </pre>
 *
 * <p>{@code AmqpRejectAndDontRequeueException} (errores non-retryable) saltea el
 * interceptor y va directo al DLQ sin consumir reintentos.
 *
 * <h2>Deserialización JSON flexible</h2>
 * {@code Jackson2JsonMessageConverter} acepta mensajes con {@code content-type:
 * text/plain} o {@code application/json}. inventory-service publica el payload
 * del outbox como String JSON con {@code text/plain}; el converter usa el tipo
 * del parámetro {@code @RabbitListener} para deserializar.
 */
@Configuration
public class RabbitMQConfig {

    // ─── Serialización JSON para mensajes ────────────────────────────────────

    @Bean
    public MessageConverter messageConverter() {
        ObjectMapper objectMapper = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        return new Jackson2JsonMessageConverter(objectMapper);
    }

    @Bean
    public RabbitTemplate rabbitTemplate(ConnectionFactory connectionFactory,
                                          MessageConverter messageConverter) {
        RabbitTemplate template = new RabbitTemplate(connectionFactory);
        template.setMessageConverter(messageConverter);
        template.setMandatory(true);
        return template;
    }

    // ─── Retry interceptor con backoff exponencial ────────────────────────────

    /**
     * Interceptor de reintentos client-side para los consumers de la Saga.
     *
     * <p>Configuración: 3 intentos máximo, backoff exponencial 500ms→1s→2s.
     * Tras agotar reintentos, {@link RejectAndDontRequeueRecoverer} hace NACK
     * → el mensaje se encamina al DLQ vía {@code x-dead-letter-exchange}.
     */
    @Bean
    public RetryOperationsInterceptor retryInterceptor() {
        org.springframework.retry.backoff.ExponentialBackOffPolicy backOff =
                new org.springframework.retry.backoff.ExponentialBackOffPolicy();
        backOff.setInitialInterval(500L);
        backOff.setMultiplier(2.0);
        backOff.setMaxInterval(2000L);

        RetryTemplate retryTemplate = new RetryTemplate();
        retryTemplate.setRetryPolicy(new SimpleRetryPolicy(3));
        retryTemplate.setBackOffPolicy(backOff);

        return RetryInterceptorBuilder.stateless()
                .retryOperations(retryTemplate)
                .recoverer(new RejectAndDontRequeueRecoverer())
                .build();
    }

    // ─── Container factory con retry ─────────────────────────────────────────

    @Bean
    public SimpleRabbitListenerContainerFactory rabbitListenerContainerFactory(
            ConnectionFactory connectionFactory,
            MessageConverter messageConverter) {
        SimpleRabbitListenerContainerFactory factory = new SimpleRabbitListenerContainerFactory();
        factory.setConnectionFactory(connectionFactory);
        factory.setMessageConverter(messageConverter);
        factory.setAcknowledgeMode(AcknowledgeMode.AUTO);
        factory.setDefaultRequeueRejected(false);   // nack sin requeue → DLQ
        factory.setPrefetchCount(10);
        factory.setAdviceChain(retryInterceptor());
        return factory;
    }

    // ─── Exchange principal ───────────────────────────────────────────────────

    @Bean
    public TopicExchange fastorderExchange() {
        return ExchangeBuilder
                .topicExchange(RabbitMQConstants.EXCHANGE)
                .durable(true)
                .build();
    }

    @Bean
    public TopicExchange deadLetterExchange() {
        return ExchangeBuilder
                .topicExchange(RabbitMQConstants.DLX)
                .durable(true)
                .build();
    }

    // ─── Queues consumidas por order-service ─────────────────────────────────

    @Bean
    public Queue stockReservedQueue() {
        return QueueBuilder.durable(RabbitMQConstants.QUEUE_STOCK_RESERVED)
                .withArguments(dlqArgs(RabbitMQConstants.DLQ_STOCK_RESERVED))
                .build();
    }

    @Bean
    public Queue stockInsufficientQueue() {
        return QueueBuilder.durable(RabbitMQConstants.QUEUE_STOCK_INSUFFICIENT)
                .withArguments(dlqArgs(RabbitMQConstants.DLQ_STOCK_INSUFFICIENT))
                .build();
    }

    @Bean
    public Queue kitchenTicketQueue() {
        return QueueBuilder.durable(RabbitMQConstants.QUEUE_KITCHEN_TICKET)
                .withArguments(dlqArgs(RabbitMQConstants.DLQ_KITCHEN_TICKET))
                .build();
    }

    @Bean
    public Queue orderReadyQueue() {
        return QueueBuilder.durable(RabbitMQConstants.QUEUE_ORDER_READY)
                .withArguments(dlqArgs(RabbitMQConstants.DLQ_ORDER_READY))
                .build();
    }

    // ─── DLQs ────────────────────────────────────────────────────────────────

    @Bean public Queue dlqStockReserved()     { return QueueBuilder.durable(RabbitMQConstants.DLQ_STOCK_RESERVED).build(); }
    @Bean public Queue dlqStockInsufficient() { return QueueBuilder.durable(RabbitMQConstants.DLQ_STOCK_INSUFFICIENT).build(); }
    @Bean public Queue dlqKitchenTicket()     { return QueueBuilder.durable(RabbitMQConstants.DLQ_KITCHEN_TICKET).build(); }
    @Bean public Queue dlqOrderReady()        { return QueueBuilder.durable(RabbitMQConstants.DLQ_ORDER_READY).build(); }

    // ─── Bindings: queues principales ─────────────────────────────────────────

    @Bean
    public Binding bindStockReserved(Queue stockReservedQueue, TopicExchange fastorderExchange) {
        return BindingBuilder.bind(stockReservedQueue)
                .to(fastorderExchange)
                .with(RabbitMQConstants.RK_STOCK_RESERVED);
    }

    @Bean
    public Binding bindStockInsufficient(Queue stockInsufficientQueue, TopicExchange fastorderExchange) {
        return BindingBuilder.bind(stockInsufficientQueue)
                .to(fastorderExchange)
                .with(RabbitMQConstants.RK_STOCK_INSUFFICIENT);
    }

    @Bean
    public Binding bindKitchenTicket(Queue kitchenTicketQueue, TopicExchange fastorderExchange) {
        return BindingBuilder.bind(kitchenTicketQueue)
                .to(fastorderExchange)
                .with(RabbitMQConstants.RK_KITCHEN_TICKET);
    }

    @Bean
    public Binding bindOrderReady(Queue orderReadyQueue, TopicExchange fastorderExchange) {
        return BindingBuilder.bind(orderReadyQueue)
                .to(fastorderExchange)
                .with(RabbitMQConstants.RK_ORDER_READY);
    }

    // ─── Bindings: DLQs → DLX ────────────────────────────────────────────────

    @Bean
    public Binding bindDlqStockReserved(Queue dlqStockReserved, TopicExchange deadLetterExchange) {
        return BindingBuilder.bind(dlqStockReserved)
                .to(deadLetterExchange)
                .with(RabbitMQConstants.DLQ_STOCK_RESERVED);
    }

    @Bean
    public Binding bindDlqStockInsufficient(Queue dlqStockInsufficient, TopicExchange deadLetterExchange) {
        return BindingBuilder.bind(dlqStockInsufficient)
                .to(deadLetterExchange)
                .with(RabbitMQConstants.DLQ_STOCK_INSUFFICIENT);
    }

    @Bean
    public Binding bindDlqKitchenTicket(Queue dlqKitchenTicket, TopicExchange deadLetterExchange) {
        return BindingBuilder.bind(dlqKitchenTicket)
                .to(deadLetterExchange)
                .with(RabbitMQConstants.DLQ_KITCHEN_TICKET);
    }

    @Bean
    public Binding bindDlqOrderReady(Queue dlqOrderReady, TopicExchange deadLetterExchange) {
        return BindingBuilder.bind(dlqOrderReady)
                .to(deadLetterExchange)
                .with(RabbitMQConstants.DLQ_ORDER_READY);
    }

    // ─── Helper ──────────────────────────────────────────────────────────────

    private Map<String, Object> dlqArgs(String dlqName) {
        return Map.of(
                "x-dead-letter-exchange",    RabbitMQConstants.DLX,
                "x-dead-letter-routing-key", dlqName,
                "x-message-ttl",             86400000    // 24h TTL en la cola principal
        );
    }
}
