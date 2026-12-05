package com.matchstick.orderbook.pipeline;

import com.matchstick.orderbook.engine.OrderLifecycleListener;
import com.matchstick.orderbook.engine.TradeListener;
import com.matchstick.orderbook.model.Order;

import java.util.Collection;
import java.util.Collections;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Thread-safe registry routing incoming orders and cancels to their dedicated
 * {@link EnginePartition} based on {@code instrumentId}.
 */
public class OrderRouter implements AutoCloseable {

    private final ConcurrentHashMap<String, EnginePartition> partitions = new ConcurrentHashMap<>();

    /**
     * Registers a new partition for the given instrument (or returns the existing one).
     */
    public EnginePartition registerPartition(String instrumentId) {
        return registerPartition(instrumentId, TradeListener.NO_OP, OrderLifecycleListener.NO_OP);
    }

    /**
     * Registers a new partition with custom listeners for the given instrument.
     */
    public EnginePartition registerPartition(String instrumentId,TradeListener tradeListener,OrderLifecycleListener lifecycleListener) {
        Objects.requireNonNull(instrumentId, "instrumentId cannot be null");
        return partitions.computeIfAbsent(instrumentId,
                id -> new EnginePartition(id, tradeListener, lifecycleListener));
    }

    /**
     * Registers an externally constructed partition.
     */
    public void registerPartition(EnginePartition partition) {
        Objects.requireNonNull(partition, "partition cannot be null");
        EnginePartition existing = partitions.putIfAbsent(partition.getInstrumentId(), partition);
        if (existing != null) {
            throw new IllegalStateException("Partition already registered for instrument: " + partition.getInstrumentId());
        }
    }

    /**
     * Routes an incoming order to its dedicated instrument partition with spin-wait backpressure.
     */
    public void routeNewOrder(Order order) {
        if (order == null) {
            throw new IllegalArgumentException("Order cannot be null");
        }
        String instrumentId = order.getInstrumentId();
        EnginePartition partition = requirePartition(instrumentId);
        partition.submitNewOrder(order);
    }

    /**
     * Routes a cancel request to its dedicated instrument partition with spin-wait backpressure.
     */
    public void routeCancel(String instrumentId, long orderId) {
        EnginePartition partition = requirePartition(instrumentId);
        partition.submitCancel(orderId);
    }

    private EnginePartition requirePartition(String instrumentId) {
        if (instrumentId == null) {
            throw new IllegalArgumentException("instrumentId cannot be null");
        }
        EnginePartition partition = partitions.get(instrumentId);
        if (partition == null) {
            throw new IllegalArgumentException("No partition registered for instrument: " + instrumentId);
        }
        return partition;
    }

    public EnginePartition getPartition(String instrumentId) {
        return partitions.get(instrumentId);
    }

    public Set<String> getRegisteredInstruments() {
        return Collections.unmodifiableSet(partitions.keySet());
    }

    public Collection<EnginePartition> getPartitions() {
        return Collections.unmodifiableCollection(partitions.values());
    }

    public void startAll() {
        for (EnginePartition partition : partitions.values()) {
            partition.start();
        }
    }

    public void shutdownAll() {
        for (EnginePartition partition : partitions.values()) {
            partition.shutdown();
        }
    }

    @Override
    public void close() {
        shutdownAll();
    }
}
