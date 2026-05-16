package com.fastorder.order.infrastructure.messaging;

/**
 * Constantes de topología RabbitMQ para order-service.
 * Centralizar aquí evita strings mágicos dispersos en el código.
 */
public final class RabbitMQConstants {

    // ─── Exchange principal (topic, durable) ─────────────────────────────────
    public static final String EXCHANGE = "fastorder.events";

    // ─── Dead Letter Exchange ─────────────────────────────────────────────────
    public static final String DLX = "fastorder.dlx";

    // ─── Routing keys publicados por order-service ────────────────────────────
    public static final String RK_ORDER_CREATED   = "order.created";
    public static final String RK_ORDER_CONFIRMED = "order.confirmed";
    public static final String RK_ORDER_CANCELLED = "order.cancelled";
    public static final String RK_ORDER_READY     = "order.ready";

    // ─── Queues consumidas por order-service ─────────────────────────────────
    public static final String QUEUE_STOCK_RESERVED      = "order-service.stock.reserved";
    public static final String QUEUE_STOCK_INSUFFICIENT  = "order-service.stock.insufficient";
    public static final String QUEUE_KITCHEN_TICKET      = "order-service.kitchen.ticket.created";
    public static final String QUEUE_ORDER_READY         = "order-service.order.ready";

    // ─── DLQs correspondientes ────────────────────────────────────────────────
    public static final String DLQ_STOCK_RESERVED     = "dlq.order-service.stock.reserved";
    public static final String DLQ_STOCK_INSUFFICIENT = "dlq.order-service.stock.insufficient";
    public static final String DLQ_KITCHEN_TICKET     = "dlq.order-service.kitchen.ticket.created";
    public static final String DLQ_ORDER_READY        = "dlq.order-service.order.ready";

    // ─── Routing keys consumidas desde otros servicios ───────────────────────
    public static final String RK_STOCK_RESERVED      = "stock.reserved";
    public static final String RK_STOCK_INSUFFICIENT  = "stock.insufficient";
    public static final String RK_KITCHEN_TICKET      = "kitchen.ticket.created";

    private RabbitMQConstants() {}
}
