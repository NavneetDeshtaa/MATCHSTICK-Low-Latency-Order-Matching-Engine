package com.matchstick.orderbook.persistence;

import com.matchstick.orderbook.model.Side;
import com.matchstick.orderbook.model.Trade;
import com.matchstick.orderbook.pipeline.OrderEventType;
import org.agrona.concurrent.OneToOneConcurrentArrayQueue;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;

/**
 * Lossless asynchronous binary write-ahead logger.
 * <p>
 * The partition's single matching thread enqueues event and trade log records into an Agrona
 * {@link OneToOneConcurrentArrayQueue} (lock-free, zero-CAS SPSC) with spin-backpressure
 * (guaranteeing zero drops). A dedicated background writer thread drains batches and flushes
 * them to disk through a 64KB {@link ByteBuffer} over {@link FileChannel}.
 */
public class AsyncFileEventLog implements AutoCloseable {

    public static final int DEFAULT_QUEUE_CAPACITY = 65_536;
    public static final int WRITE_BUFFER_SIZE = 64 * 1024; // 64KB buffer
    private static final int DRAIN_BATCH_LIMIT = 4096;

    private static final class LogEntry {
        final boolean isTrade;
        final OrderEventType eventType;
        final long idOrSeq;
        final long orderIdOrBuyId;
        final long sellOrderId;
        final int price;
        final int quantity;
        final Side side;
        final long timestamp;

        private LogEntry(boolean isTrade,
                         OrderEventType eventType,
                         long idOrSeq,
                         long orderIdOrBuyId,
                         long sellOrderId,
                         int price,
                         int quantity,
                         Side side,
                         long timestamp) {
            this.isTrade = isTrade;
            this.eventType = eventType;
            this.idOrSeq = idOrSeq;
            this.orderIdOrBuyId = orderIdOrBuyId;
            this.sellOrderId = sellOrderId;
            this.price = price;
            this.quantity = quantity;
            this.side = side;
            this.timestamp = timestamp;
        }

        static LogEntry event(OrderEventType type, long seq, long orderId, int price, int qty, Side side, long ts) {
            return new LogEntry(false, type, seq, orderId, 0L, price, qty, side, ts);
        }

        static LogEntry trade(long tradeId, long buyId, long sellId, int price, int qty, long ts) {
            return new LogEntry(true, null, tradeId, buyId, sellId, price, qty, null, ts);
        }
    }

    private final String instrumentId;
    private final Path eventsFile;
    private final Path tradesFile;
    private final OneToOneConcurrentArrayQueue<LogEntry> queue;
    private final ByteBuffer eventBuffer;
    private final ByteBuffer tradeBuffer;
    private final Consumer<LogEntry> drainConsumer;

    private FileChannel eventChannel;
    private FileChannel tradeChannel;
    private Thread writerThread;

    private volatile boolean running;
    private volatile long loggedEventCount;
    private volatile long loggedTradeCount;
    private volatile IOException writerFailure;

    public AsyncFileEventLog(String instrumentId, Path dataDirectory) {
        this(instrumentId, dataDirectory.resolve("events.bin"), dataDirectory.resolve("trades.bin"), DEFAULT_QUEUE_CAPACITY);
    }

    public AsyncFileEventLog(String instrumentId, Path eventsFile, Path tradesFile, int queueCapacity) {
        this.instrumentId = Objects.requireNonNull(instrumentId, "instrumentId cannot be null");
        this.eventsFile = Objects.requireNonNull(eventsFile, "eventsFile cannot be null");
        this.tradesFile = Objects.requireNonNull(tradesFile, "tradesFile cannot be null");
        this.queue = new OneToOneConcurrentArrayQueue<>(queueCapacity);
        this.eventBuffer = ByteBuffer.allocateDirect(WRITE_BUFFER_SIZE);
        this.tradeBuffer = ByteBuffer.allocateDirect(WRITE_BUFFER_SIZE);
        this.drainConsumer = this::appendEntryToBuffer;
    }

    public synchronized void start() {
        if (running) {
            return;
        }
        try {
            if (eventsFile.getParent() != null) {
                Files.createDirectories(eventsFile.getParent());
            }
            if (tradesFile.getParent() != null) {
                Files.createDirectories(tradesFile.getParent());
            }
            this.eventChannel = FileChannel.open(eventsFile,
                    StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND);
            this.tradeChannel = FileChannel.open(tradesFile,
                    StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to open WAL files for " + instrumentId, e);
        }

        this.running = true;
        this.writerFailure = null;
        this.writerThread = new Thread(this::writerLoop, "event-log-writer-" + instrumentId);
        this.writerThread.setDaemon(true);
        this.writerThread.start();
    }

    public void logNewOrder(long sequenceId, long orderId, int price, int quantity, Side side, long timestamp) {
        enqueueWithBackpressure(LogEntry.event(OrderEventType.NEW_ORDER, sequenceId, orderId, price, quantity, side, timestamp));
    }

    public void logCancel(long sequenceId, long orderId, long timestamp) {
        enqueueWithBackpressure(LogEntry.event(OrderEventType.CANCEL, sequenceId, orderId, 0, 0, null, timestamp));
    }

    public void logTrade(Trade trade) {
        enqueueWithBackpressure(LogEntry.trade(
                trade.getTradeId(),
                trade.getBuyOrderId(),
                trade.getSellOrderId(),
                trade.getPrice(),
                trade.getQuantity(),
                trade.getTimestamp()
        ));
    }

    private void enqueueWithBackpressure(LogEntry entry) {
        while (!queue.offer(entry)) {
            if (!running) {
                throw new IllegalStateException("AsyncFileEventLog is stopped for instrument: " + instrumentId);
            }
            Thread.onSpinWait();
        }
    }

    private void writerLoop() {
        try {
            while (running || !queue.isEmpty()) {
                int drained = queue.drain(drainConsumer, DRAIN_BATCH_LIMIT);
                if (drained > 0) {
                    flushBuffers(false);
                } else {
                    Thread.onSpinWait();
                }
            }
            flushBuffers(true);
        } catch (IOException e) {
            this.writerFailure = e;
        }
    }

    private void appendEntryToBuffer(LogEntry entry) {
        try {
            if (entry.isTrade) {
                if (tradeBuffer.remaining() < BinaryLogSerializer.TRADE_RECORD_SIZE) {
                    flushChannel(tradeChannel, tradeBuffer, false);
                }
                BinaryLogSerializer.serializeTrade(
                        tradeBuffer,
                        entry.idOrSeq,
                        entry.orderIdOrBuyId,
                        entry.sellOrderId,
                        entry.price,
                        entry.quantity,
                        entry.timestamp
                );
                loggedTradeCount++;
            } else {
                if (eventBuffer.remaining() < BinaryLogSerializer.EVENT_RECORD_SIZE) {
                    flushChannel(eventChannel, eventBuffer, false);
                }
                BinaryLogSerializer.serializeEvent(
                        eventBuffer,
                        entry.eventType,
                        entry.idOrSeq,
                        entry.orderIdOrBuyId,
                        entry.price,
                        entry.quantity,
                        entry.side,
                        entry.timestamp
                );
                loggedEventCount++;
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private void flushBuffers(boolean forceDisk) throws IOException {
        flushChannel(eventChannel, eventBuffer, forceDisk);
        flushChannel(tradeChannel, tradeBuffer, forceDisk);
    }

    private static void flushChannel(FileChannel channel, ByteBuffer buffer, boolean forceDisk) throws IOException {
        if (channel == null) {
            return;
        }
        if (buffer.position() > 0) {
            buffer.flip();
            while (buffer.hasRemaining()) {
                channel.write(buffer);
            }
            buffer.clear();
        }
        if (forceDisk) {
            channel.force(true);
        }
    }

    /**
     * Waits until at least {@code expectedEvents} have been flushed to disk.
     */
    public boolean awaitLoggedEvents(long expectedEvents, long timeoutMs) {
        long deadline = System.nanoTime() + timeoutMs * 1_000_000L;
        while (loggedEventCount < expectedEvents) {
            if (writerFailure != null) {
                throw new UncheckedIOException(writerFailure);
            }
            if (System.nanoTime() >= deadline) {
                return false;
            }
            Thread.onSpinWait();
        }
        return true;
    }

    @Override
    public synchronized void close() {
        if (!running && writerThread == null) {
            return;
        }
        running = false;
        Thread thread = writerThread;
        writerThread = null;
        if (thread != null) {
            try {
                thread.join(5000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        closeQuietly(eventChannel);
        closeQuietly(tradeChannel);
        eventChannel = null;
        tradeChannel = null;
        if (writerFailure != null) {
            throw new UncheckedIOException("AsyncFileEventLog background writer failed", writerFailure);
        }
    }

    private static void closeQuietly(FileChannel channel) {
        if (channel != null) {
            try {
                channel.close();
            } catch (IOException ignored) {
            }
        }
    }

    public static List<LoggedEventRecord> readAllEvents(Path eventsFile) throws IOException {
        if (!Files.exists(eventsFile)) {
            return List.of();
        }
        byte[] bytes = Files.readAllBytes(eventsFile);
        ByteBuffer buffer = ByteBuffer.wrap(bytes);
        List<LoggedEventRecord> records = new ArrayList<>(bytes.length / BinaryLogSerializer.EVENT_RECORD_SIZE);
        while (buffer.hasRemaining()) {
            records.add(BinaryLogSerializer.deserializeEvent(buffer));
        }
        return records;
    }

    public static List<LoggedTradeRecord> readAllTrades(Path tradesFile) throws IOException {
        if (!Files.exists(tradesFile)) {
            return List.of();
        }
        byte[] bytes = Files.readAllBytes(tradesFile);
        ByteBuffer buffer = ByteBuffer.wrap(bytes);
        List<LoggedTradeRecord> records = new ArrayList<>(bytes.length / BinaryLogSerializer.TRADE_RECORD_SIZE);
        while (buffer.hasRemaining()) {
            records.add(BinaryLogSerializer.deserializeTrade(buffer));
        }
        return records;
    }

    public Path getEventsFile() {
        return eventsFile;
    }

    public Path getTradesFile() {
        return tradesFile;
    }

    public long getLoggedEventCount() {
        return loggedEventCount;
    }

    public long getLoggedTradeCount() {
        return loggedTradeCount;
    }

    public boolean isRunning() {
        return running;
    }
}
