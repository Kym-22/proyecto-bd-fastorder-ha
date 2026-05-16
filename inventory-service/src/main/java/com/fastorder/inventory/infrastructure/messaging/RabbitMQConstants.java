package com.fastorder.inventory.infrastructure.messaging;

public final class RabbitMQConstants {

    public static final String EXCHANGE = "fastorder.events";
    public static final String DLX      = "fastorder.dlx";

    // Routing keys publicados por inventory-service
    public static final String RK_STOCK_RESERVED     = "stock.reserved";
    public static final String RK_STOCK_INSUFFICIENT = "stock.insufficient";
    public static final String RK_STOCK_RELEASED     = "stock.released";

    // Queues consumidas por inventory-service
    public static final String QUEUE_ORDER_CREATED   = "inventory-service.order.created";
    public static final String QUEUE_ORDER_CANCELLED = "inventory-service.order.cancelled";

    // DLQs
    public static final String DLQ_ORDER_CREATED   = "dlq.inventory-service.order.created";
    public static final String DLQ_ORDER_CANCELLED = "dlq.inventory-service.order.cancelled";

    // Routing keys consumidas
    public static final String RK_ORDER_CREATED   = "order.created";
    public static final String RK_ORDER_CANCELLED = "order.cancelled";

    private RabbitMQConstants() {}
}
