package com.matchstick.orderbook.pipeline;

import com.lmax.disruptor.BusySpinWaitStrategy;
import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.dsl.Disruptor;
import com.lmax.disruptor.dsl.ProducerType;
import com.matchstick.orderbook.model.Order;

import java.util.Objects;
import java.util.concurrent.ThreadFactory;

/**
 * Encapsulates an LMAX Disruptor ring buffer configured with {@link ProducerType#SINGLE}
 * and {@link BusySpinWaitStrategy} for sub-microsecond, lock-free consumption by a single
 * matching engine thread.
 */
public class DisruptorEventProcessor {

    public static final int DEFAULT_RING_BUFFER_SIZE = 65_536;

    private final Disruptor<OrderEvent> disruptor;
    private final RingBuffer<OrderEvent> ringBuffer;
    private final MatchingEventHandler eventHandler;
    private volatile boolean started;

    public DisruptorEventProcessor(String instrumentId, MatchingEventHandler eventHandler) {
        this(instrumentId, DEFAULT_RING_BUFFER_SIZE, eventHandler);
    }

    public DisruptorEventProcessor(String instrumentId, int ringBufferSize, MatchingEventHandler eventHandler) {
        Objects.requireNonNull(instrumentId, "instrumentId cannot be null");
        this.eventHandler = Objects.requireNonNull(eventHandler, "eventHandler cannot be null");
        if (Integer.bitCount(ringBufferSize) != 1 || ringBufferSize < 2) {
            throw new IllegalArgumentException("ringBufferSize must be a power of 2 >= 2, got: " + ringBufferSize);
        }

        ThreadFactory consumerThreadFactory = runnable -> {
            Thread thread = new Thread(runnable, "matching-engine-" + instrumentId);
            thread.setDaemon(true);
            return thread;
        };

        this.disruptor = new Disruptor<>(
                OrderEvent.FACTORY,
                ringBufferSize,
                consumerThreadFactory,
                ProducerType.SINGLE,
                new BusySpinWaitStrategy()
        );
        this.disruptor.handleEventsWith(this.eventHandler);
        this.ringBuffer = this.disruptor.getRingBuffer();
    }

    public void start() {
        if (!started) {
            disruptor.start();
            started = true;
        }
    }

    /**
     * Publishes a NEW_ORDER event into the ring buffer.
     * Must only be called by the single designated writer thread ({@link IngressPublisher}).
     */
    public long publishNewOrder(Order order) {
        return publishNewOrder(order, 0L);
    }

    public long publishNewOrder(Order order, long ingressNanoTime) {
        long sequence = ringBuffer.next();
        try {
            OrderEvent event = ringBuffer.get(sequence);
            event.setNewOrder(sequence, order, ingressNanoTime);
        } finally {
            ringBuffer.publish(sequence);
        }
        return sequence;
    }

    /**
     * Publishes a CANCEL event into the ring buffer.
     * Must only be called by the single designated writer thread ({@link IngressPublisher}).
     */
    public long publishCancel(long orderId) {
        return publishCancel(orderId, 0L);
    }

    public long publishCancel(long orderId, long ingressNanoTime) {
        long sequence = ringBuffer.next();
        try {
            OrderEvent event = ringBuffer.get(sequence);
            event.setCancel(sequence, orderId, ingressNanoTime);
        } finally {
            ringBuffer.publish(sequence);
        }
        return sequence;
    }

    /**
     * Publishes a pre-decoded {@link IngressCommand} into the ring buffer on the single writer thread.
     */
    public long publishCommand(IngressCommand command) {
        if (command.getEventType() == OrderEventType.NEW_ORDER) {
            return publishNewOrder(command.getOrder(), command.getIngressNanoTime());
        } else {
            return publishCancel(command.getOrderId(), command.getIngressNanoTime());
        }
    }

    public void shutdown() {
        if (started) {
            disruptor.shutdown();
            started = false;
        }
    }

    public RingBuffer<OrderEvent> getRingBuffer() {
        return ringBuffer;
    }

    public int getBufferSize() {
        return ringBuffer.getBufferSize();
    }

    public long getCursor() {
        return ringBuffer.getCursor();
    }

    public MatchingEventHandler getEventHandler() {
        return eventHandler;
    }

    public boolean isStarted() {
        return started;
    }
}
