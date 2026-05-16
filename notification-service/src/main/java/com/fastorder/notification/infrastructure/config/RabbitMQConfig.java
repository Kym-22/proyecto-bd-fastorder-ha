package com.fastorder.notification.infrastructure.config;

import com.fastorder.notification.infrastructure.messaging.RabbitMQConstants;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.springframework.amqp.core.*;
import org.springframework.amqp.rabbit.config.RetryInterceptorBuilder;
import org.springframework.amqp.rabbit.config.SimpleRabbitListenerContainerFactory;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.retry.RejectAndDontRequeueRecoverer;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.retry.interceptor.RetryOperationsInterceptor;

import java.util.Map;

@Configuration
public class RabbitMQConfig {

    @Bean
    public ObjectMapper objectMapper() {
        return new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
    }

    @Bean
    public MessageConverter messageConverter(ObjectMapper objectMapper) {
        return new Jackson2JsonMessageConverter(objectMapper);
    }

    @Bean
    public RetryOperationsInterceptor retryInterceptor() {
        return RetryInterceptorBuilder.stateless()
                .maxAttempts(3)
                .backOffOptions(500, 2.0, 10_000)
                .recoverer(new RejectAndDontRequeueRecoverer())
                .build();
    }

    @Bean
    public SimpleRabbitListenerContainerFactory rabbitListenerContainerFactory(
            ConnectionFactory cf, MessageConverter mc, RetryOperationsInterceptor retryInterceptor) {
        SimpleRabbitListenerContainerFactory f = new SimpleRabbitListenerContainerFactory();
        f.setConnectionFactory(cf);
        f.setMessageConverter(mc);
        f.setAcknowledgeMode(AcknowledgeMode.AUTO);
        f.setDefaultRequeueRejected(false);
        f.setAdviceChain(retryInterceptor);
        return f;
    }

    @Bean public TopicExchange fastorderExchange() {
        return ExchangeBuilder.topicExchange(RabbitMQConstants.EXCHANGE).durable(true).build();
    }
    @Bean public TopicExchange deadLetterExchange() {
        return ExchangeBuilder.topicExchange(RabbitMQConstants.DLX).durable(true).build();
    }

    @Bean
    public Queue allEventsQueue() {
        return QueueBuilder.durable(RabbitMQConstants.QUEUE_ALL_EVENTS)
                .withArguments(Map.of(
                        "x-dead-letter-exchange",    RabbitMQConstants.DLX,
                        "x-dead-letter-routing-key", RabbitMQConstants.DLQ_ALL_EVENTS,
                        "x-message-ttl",             86400000
                )).build();
    }

    @Bean public Queue dlqAllEvents() {
        return QueueBuilder.durable(RabbitMQConstants.DLQ_ALL_EVENTS).build();
    }

    // Binding con wildcard # — recibe TODOS los eventos del exchange
    @Bean
    public Binding bindAllEvents(Queue allEventsQueue, TopicExchange fastorderExchange) {
        return BindingBuilder.bind(allEventsQueue).to(fastorderExchange)
                .with(RabbitMQConstants.RK_ALL);
    }
}
