package com.fastorder.kitchen.infrastructure.messaging;

public final class RabbitMQConstants {

    public static final String EXCHANGE = "fastorder.events";
    public static final String DLX      = "fastorder.dlx";

    // Routing keys publicados
    public static final String RK_KITCHEN_TICKET_CREATED = "kitchen.ticket.created";
    public static final String RK_ORDER_READY            = "order.ready";
    public static final String RK_KITCHEN_REJECTED       = "kitchen.rejected";

    // Queues consumidas
    public static final String QUEUE_ORDER_CONFIRMED = "kitchen-service.order.confirmed";
    public static final String DLQ_ORDER_CONFIRMED   = "dlq.kitchen-service.order.confirmed";

    // Routing keys consumidas
    public static final String RK_ORDER_CONFIRMED = "order.confirmed";

    private RabbitMQConstants() {}
}
