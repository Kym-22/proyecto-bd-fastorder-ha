package com.fastorder.notification.infrastructure.messaging;

public final class RabbitMQConstants {

    public static final String EXCHANGE = "fastorder.events";
    public static final String DLX      = "fastorder.dlx";

    // Una sola queue con wildcard para recibir todos los eventos del dominio
    public static final String QUEUE_ALL_EVENTS = "notification-service.all-events";
    public static final String DLQ_ALL_EVENTS   = "dlq.notification-service.all-events";

    // Routing key wildcard: captura order.*, stock.*, kitchen.*
    public static final String RK_ALL = "#";

    private RabbitMQConstants() {}
}
