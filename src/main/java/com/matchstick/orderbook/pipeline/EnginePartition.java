package com.matchstick.orderbook.pipeline;

import com.matchstick.orderbook.engine.MatchingEngine;
import com.matchstick.orderbook.engine.OrderBook;
import com.matchstick.orderbook.engine.OrderLifecycleListener;
import com.matchstick.orderbook.engine.TradeListener;
import com.matchstick.orderbook.gateway.MarketDataPublisher;
import com.matchstick.orderbook.model.Order;
import com.matchstick.orderbook.persistence.AsyncFileEventLog;
import com.matchstick.orderbook.persistence.SnapshotManager;
import com.matchstick.orderbook.pool.SequenceGenerator;
import com.matchstick.orderbook.pool.TradePool;
import org.HdrHistogram.SingleWriterRecorder;

import java.nio.file.Path;
import java.util.Objects;

/**
 * Shared-nothing execution pipeline dedicated to a single financial instrument.
 * Encapsulates an {@link OrderBook}, {@link MatchingEngine}, {@link DisruptorEventProcessor},
 * {@link IngressPublisher}, and optional Phase 4 WAL/snapshot persistence.
 */
public class EnginePartition implements AutoCloseable {

    private final String instrumentId;
    private final OrderBook orderBook;
    private final TradePool tradePool;
    private final SequenceGenerator sequenceGenerator;
    private final MatchingEngine matchingEngine;
    private final MatchingEventHandler eventHandler;
    private final DisruptorEventProcessor eventProcessor;
    private final IngressPublisher ingressPublisher;
    private final AsyncFileEventLog eventLog;
    private final SnapshotManager snapshotManager;
    private final SingleWriterRecorder latencyRecorder;

    public EnginePartition(String instrumentId) {
        this(instrumentId, TradeListener.NO_OP, OrderLifecycleListener.NO_OP,
                IngressPublisher.DEFAULT_QUEUE_CAPACITY, DisruptorEventProcessor.DEFAULT_RING_BUFFER_SIZE,
                null, 0L);
    }

    public EnginePartition(String instrumentId, TradeListener tradeListener, OrderLifecycleListener lifecycleListener) {
        this(instrumentId, tradeListener, lifecycleListener,
                IngressPublisher.DEFAULT_QUEUE_CAPACITY, DisruptorEventProcessor.DEFAULT_RING_BUFFER_SIZE,
                null, 0L);
    }

    public EnginePartition(String instrumentId,
                           TradeListener tradeListener,
                           OrderLifecycleListener lifecycleListener,
                           int ingressQueueCapacity,
                           int ringBufferSize) {
        this(instrumentId, tradeListener, lifecycleListener,
                ingressQueueCapacity, ringBufferSize, null, 0L);
    }

    public EnginePartition(String instrumentId,
                           TradeListener tradeListener,
                           OrderLifecycleListener lifecycleListener,
                           Path dataDirectory,
                           long snapshotInterval) {
        this(instrumentId, tradeListener, lifecycleListener,
                IngressPublisher.DEFAULT_QUEUE_CAPACITY, DisruptorEventProcessor.DEFAULT_RING_BUFFER_SIZE,
                dataDirectory, snapshotInterval);
    }

    public EnginePartition(String instrumentId,
                           TradeListener tradeListener,
                           OrderLifecycleListener lifecycleListener,
                           int ingressQueueCapacity,
                           int ringBufferSize,
                           Path dataDirectory,
                           long snapshotInterval) {
        this(instrumentId, tradeListener, lifecycleListener, ingressQueueCapacity, ringBufferSize,
                dataDirectory, snapshotInterval, null);
    }

    public EnginePartition(String instrumentId,
                           TradeListener tradeListener,
                           OrderLifecycleListener lifecycleListener,
                           int ingressQueueCapacity,
                           int ringBufferSize,
                           Path dataDirectory,
                           long snapshotInterval,
                           MarketDataPublisher marketDataPublisher) {
        this(instrumentId, tradeListener, lifecycleListener, ingressQueueCapacity, ringBufferSize,
                dataDirectory, snapshotInterval, marketDataPublisher, false);
    }

    public EnginePartition(String instrumentId,
                           TradeListener tradeListener,
                           OrderLifecycleListener lifecycleListener,
                           int ingressQueueCapacity,
                           int ringBufferSize,
                           Path dataDirectory,
                           long snapshotInterval,
                           MarketDataPublisher marketDataPublisher,
                           boolean enableLatencyMetrics) {
        this.instrumentId = Objects.requireNonNull(instrumentId, "instrumentId cannot be null");
        this.orderBook = new OrderBook(instrumentId);
        this.tradePool = new TradePool();
        this.sequenceGenerator = new SequenceGenerator();
        this.latencyRecorder = enableLatencyMetrics
                ? new SingleWriterRecorder(1L, MatchingEventHandler.MAX_TRACKABLE_LATENCY_NS, 2)
                : null;

        if (dataDirectory != null) {
            this.eventLog = new AsyncFileEventLog(instrumentId, dataDirectory);
            this.snapshotManager = new SnapshotManager(dataDirectory);
        } else {
            this.eventLog = null;
            this.snapshotManager = null;
        }

        TradeListener delegateTradeListener = tradeListener != null ? tradeListener : TradeListener.NO_OP;
        TradeListener effectiveTradeListener = trade -> {
            if (this.eventLog != null) {
                this.eventLog.logTrade(trade);
            }
            if (marketDataPublisher != null) {
                marketDataPublisher.offerTrade(this.instrumentId, trade);
            }
            delegateTradeListener.onTrade(trade);
        };

        this.matchingEngine = new MatchingEngine(
                this.orderBook,
                this.tradePool,
                this.sequenceGenerator,
                effectiveTradeListener,
                lifecycleListener
        );
        this.eventHandler = new MatchingEventHandler(
                this.matchingEngine,
                this.eventLog,
                this.snapshotManager,
                snapshotInterval,
                marketDataPublisher,
                this.latencyRecorder
        );
        this.eventProcessor = new DisruptorEventProcessor(instrumentId, ringBufferSize, this.eventHandler);
        this.ingressPublisher = new IngressPublisher(instrumentId, ingressQueueCapacity, this.eventProcessor);
    }

    public synchronized void start() {
        if (eventLog != null) {
            eventLog.start();
        }
        eventProcessor.start();
        ingressPublisher.start();
    }

    public synchronized void shutdown() {
        ingressPublisher.shutdown();
        eventProcessor.shutdown();
        if (eventLog != null) {
            eventLog.close();
        }
    }

    @Override
    public void close() {
        shutdown();
    }

    public void submitNewOrder(Order order) {
        ingressPublisher.submitNewOrder(order);
    }

    public void submitCancel(long orderId) {
        ingressPublisher.submitCancel(orderId);
    }

    public boolean trySubmitNewOrder(Order order) {
        return ingressPublisher.trySubmitNewOrder(order);
    }

    public boolean trySubmitCancel(long orderId) {
        return ingressPublisher.trySubmitCancel(orderId);
    }

    /**
     * Waits until at least {@code expectedCount} events have been processed by the matching thread.
     */
    public boolean awaitProcessed(long expectedCount, long timeoutMs) {
        long deadline = System.nanoTime() + timeoutMs * 1_000_000L;
        while (eventHandler.getProcessedCount() < expectedCount) {
            if (System.nanoTime() >= deadline) {
                return false;
            }
            Thread.onSpinWait();
        }
        return true;
    }

    public String getInstrumentId() {
        return instrumentId;
    }

    public OrderBook getOrderBook() {
        return orderBook;
    }

    public MatchingEngine getMatchingEngine() {
        return matchingEngine;
    }

    public DisruptorEventProcessor getEventProcessor() {
        return eventProcessor;
    }

    public IngressPublisher getIngressPublisher() {
        return ingressPublisher;
    }

    public AsyncFileEventLog getEventLog() {
        return eventLog;
    }

    public SnapshotManager getSnapshotManager() {
        return snapshotManager;
    }

    public SingleWriterRecorder getLatencyRecorder() {
        return latencyRecorder;
    }

    public long getProcessedEventCount() {
        return eventHandler.getProcessedCount();
    }
}
