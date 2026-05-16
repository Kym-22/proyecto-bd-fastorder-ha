package com.fastorder.kitchen.infrastructure.config;

import com.fastorder.kitchen.infrastructure.messaging.RabbitMQConstants;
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
 * Configuración de RabbitMQ para kitchen-service.
 *
 * <h2>Topología</h2>
 * <pre>
 *   fastorder.events (topic exchange)
 *       └── order.confirmed → kitchen-service.order.confirmed → [DLQ]
 *
 *   fastorder.dlx (dead letter exchange)
 *       └── dlq.kitchen-service.order.confirmed
 * </pre>
 *
 * <h2>Retry interceptor (client-side)</h2>
 * <pre>
 *   Intento 1 → RetryableKitchenException
 *   espera 500ms
 *   Intento 2 → falla
 *   espera 1000ms
 *   Intento 3 → falla
 *   RejectAndDontRequeueRecoverer → NACK → DLQ
 * </pre>
 *
 * <p>{@code AmqpRejectAndDontRequeueException} (non-retryable) salta el interceptor
 * y va directo al DLQ sin consumir reintentos.
 *
 * <h2>Deserialización JSON</h2>
 * {@code Jackson2JsonMessageConverter} acepta {@code content-type: text/plain} y
 * {@code application/json}. El outbox de order-service publica el payload como String
 * JSON (text/plain); el converter usa el tipo del parámetro {@code @RabbitListener}
 * ({@code OrderConfirmedEvent}) para deserializar.
 */
@Configuration
public class RabbitMQConfig {

    // ─── Serialización ────────────────────────────────────────────────────────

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

    // ─── Retry interceptor ────────────────────────────────────────────────────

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

    // ─── Container factory ────────────────────────────────────────────────────

    @Bean
    public SimpleRabbitListenerContainerFactory rabbitListenerContainerFactory(
            ConnectionFactory connectionFactory,
            MessageConverter messageConverter) {
        SimpleRabbitListenerContainerFactory factory = new SimpleRabbitListenerContainerFactory();
        factory.setConnectionFactory(connectionFactory);
        factory.setMessageConverter(messageConverter);
        factory.setAcknowledgeMode(AcknowledgeMode.AUTO);
        factory.setDefaultRequeueRejected(false);
        factory.setPrefetchCount(10);
        factory.setAdviceChain(retryInterceptor());
        return factory;
    }

    // ─── Exchanges ────────────────────────────────────────────────────────────

    @Bean
    public TopicExchange fastorderExchange() {
        return ExchangeBuilder.topicExchange(RabbitMQConstants.EXCHANGE).durable(true).build();
    }

    @Bean
    public TopicExchange deadLetterExchange() {
        return ExchangeBuilder.topicExchange(RabbitMQConstants.DLX).durable(true).build();
    }

    // ─── Queue principal + DLQ ────────────────────────────────────────────────

    @Bean
    public Queue orderConfirmedQueue() {
        return QueueBuilder.durable(RabbitMQConstants.QUEUE_ORDER_CONFIRMED)
                .withArguments(Map.of(
                        "x-dead-letter-exchange",    RabbitMQConstants.DLX,
                        "x-dead-letter-routing-key", RabbitMQConstants.DLQ_ORDER_CONFIRMED,
                        "x-message-ttl",             86400000
                )).build();
    }

    @Bean
    public Queue dlqOrderConfirmed() {
        return QueueBuilder.durable(RabbitMQConstants.DLQ_ORDER_CONFIRMED).build();
    }

    // ─── Bindings ─────────────────────────────────────────────────────────────

    @Bean
    public Binding bindOrderConfirmed(Queue orderConfirmedQueue, TopicExchange fastorderExchange) {
        return BindingBuilder.bind(orderConfirmedQueue)
                .to(fastorderExchange)
                .with(RabbitMQConstants.RK_ORDER_CONFIRMED);
    }

    @Bean
    public Binding bindDlqOrderConfirmed(Queue dlqOrderConfirmed, TopicExchange deadLetterExchange) {
        return BindingBuilder.bind(dlqOrderConfirmed)
                .to(deadLetterExchange)
                .with(RabbitMQConstants.DLQ_ORDER_CONFIRMED);
    }
}
