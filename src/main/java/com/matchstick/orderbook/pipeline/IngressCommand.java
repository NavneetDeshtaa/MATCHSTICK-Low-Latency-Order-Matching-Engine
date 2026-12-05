package com.matchstick.orderbook.pipeline;

import com.matchstick.orderbook.model.Order;

/**
 * Lightweight command envelope submitted through the Agrona MPSC ingress queue.
 */
public final class IngressCommand {

    private final OrderEventType eventType;
    private final Order order;
    private final long orderId;
    private final long ingressNanoTime;

    private IngressCommand(OrderEventType eventType, Order order, long orderId, long ingressNanoTime) {
        this.eventType = eventType;
        this.order = order;
        this.orderId = orderId;
        this.ingressNanoTime = ingressNanoTime;
    }

    public static IngressCommand newOrder(Order order) {
        return new IngressCommand(OrderEventType.NEW_ORDER, order,
                order != null ? order.getOrderId() : 0L, System.nanoTime());
    }

    public static IngressCommand cancel(long orderId) {
        return new IngressCommand(OrderEventType.CANCEL, null, orderId, System.nanoTime());
    }

    public OrderEventType getEventType() {
        return eventType;
    }

    public Order getOrder() {
        return order;
    }

    public long getOrderId() {
        return orderId;
    }

    public long getIngressNanoTime() {
        return ingressNanoTime;
    }
}
