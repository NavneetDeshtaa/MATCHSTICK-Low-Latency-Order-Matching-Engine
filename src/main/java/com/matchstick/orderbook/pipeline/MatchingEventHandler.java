package com.matchstick.orderbook.pipeline;

import com.lmax.disruptor.EventHandler;
import com.matchstick.orderbook.engine.MatchingEngine;
import com.matchstick.orderbook.gateway.MarketDataPublisher;
import com.matchstick.orderbook.model.Order;
import com.matchstick.orderbook.model.Side;
import com.matchstick.orderbook.persistence.AsyncFileEventLog;
import com.matchstick.orderbook.persistence.SnapshotManager;
import org.HdrHistogram.SingleWriterRecorder;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Objects;

/**
 * Sole Disruptor consumer executing events sequentially on the single-threaded {@link MatchingEngine}.
 * Optionally appends processed events to an {@link AsyncFileEventLog}, triggers
 * periodic checkpoints via {@link SnapshotManager}, offers non-blocking L2 depth
 * updates to {@link MarketDataPublisher}, and records wait-free {@link SingleWriterRecorder}
 * end-to-end hop latencies.
 */
public class MatchingEventHandler implements EventHandler<OrderEvent> {

    public static final long MAX_TRACKABLE_LATENCY_NS = 60_000_000_000L; // 60 seconds

    private final MatchingEngine matchingEngine;
    private final AsyncFileEventLog eventLog;
    private final SnapshotManager snapshotManager;
    private final long snapshotInterval;
    private final MarketDataPublisher marketDataPublisher;
    private final SingleWriterRecorder latencyRecorder;
    private volatile long processedCount;

    public MatchingEventHandler(MatchingEngine matchingEngine) {
        this(matchingEngine, null, null, 0L, null, null);
    }

    public MatchingEventHandler(MatchingEngine matchingEngine,
                                AsyncFileEventLog eventLog,
                                SnapshotManager snapshotManager,
                                long snapshotInterval) {
        this(matchingEngine, eventLog, snapshotManager, snapshotInterval, null, null);
    }

    public MatchingEventHandler(MatchingEngine matchingEngine,
                                AsyncFileEventLog eventLog,
                                SnapshotManager snapshotManager,
                                long snapshotInterval,
                                MarketDataPublisher marketDataPublisher) {
        this(matchingEngine, eventLog, snapshotManager, snapshotInterval, marketDataPublisher, null);
    }

    public MatchingEventHandler(MatchingEngine matchingEngine,
                                AsyncFileEventLog eventLog,
                                SnapshotManager snapshotManager,
                                long snapshotInterval,
                                MarketDataPublisher marketDataPublisher,
                                SingleWriterRecorder latencyRecorder) {
        this.matchingEngine = Objects.requireNonNull(matchingEngine, "MatchingEngine cannot be null");
        this.eventLog = eventLog;
        this.snapshotManager = snapshotManager;
        this.snapshotInterval = snapshotInterval;
        this.marketDataPublisher = marketDataPublisher;
        this.latencyRecorder = latencyRecorder;
    }

    @Override
    public void onEvent(OrderEvent event, long sequence, boolean endOfBatch) {
        long eventSeq = sequence + 1;
        OrderEventType type = event.getEventType();

        if (type == OrderEventType.NEW_ORDER) {
            Order order = event.getOrder();
            // Capture incoming order attributes before matching mutates remaining quantity
            long orderId = order.getOrderId();
            int price = order.getPrice();
            int originalQuantity = order.getQuantity();
            Side side = order.getSide();
            long timestamp = order.getTimestamp();

            matchingEngine.onNewOrder(order);
            if (eventLog != null) {
                eventLog.logNewOrder(eventSeq, orderId, price, originalQuantity, side, timestamp);
            }
        } else if (type == OrderEventType.CANCEL) {
            long orderId = event.getOrderId();
            matchingEngine.onCancel(orderId);
            if (eventLog != null) {
                eventLog.logCancel(eventSeq, orderId, 0L);
            }
        }

        if (snapshotManager != null && snapshotInterval > 0 && (eventSeq % snapshotInterval == 0)) {
            try {
                snapshotManager.saveSnapshot(
                        matchingEngine.getOrderBook(),
                        eventSeq,
                        matchingEngine.getSequenceGenerator()
                );
            } catch (IOException e) {
                throw new UncheckedIOException("Failed to write periodic snapshot at sequence " + eventSeq, e);
            }
        }

        long ingressNanoTime = event.getIngressNanoTime();
        event.clear();
        processedCount++;

        if (latencyRecorder != null && ingressNanoTime > 0L) {
            long latencyNs = System.nanoTime() - ingressNanoTime;
            if (latencyNs >= 0L) {
                latencyRecorder.recordValue(Math.min(latencyNs, MAX_TRACKABLE_LATENCY_NS));
            }
        }

        if (endOfBatch && marketDataPublisher != null) {
            marketDataPublisher.offerBookDepth(matchingEngine.getOrderBook());
        }
    }

    public long getProcessedCount() {
        return processedCount;
    }

    public MatchingEngine getMatchingEngine() {
        return matchingEngine;
    }
}
