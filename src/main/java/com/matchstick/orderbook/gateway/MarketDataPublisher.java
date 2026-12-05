package com.matchstick.orderbook.gateway;

import com.matchstick.orderbook.engine.OrderBook;
import com.matchstick.orderbook.engine.PriceLevel;
import com.matchstick.orderbook.model.Trade;
import org.agrona.concurrent.ManyToOneConcurrentArrayQueue;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * Non-blocking outbound market data broadcaster.
 * <p>
 * Matching engine threads offer {@code TRADE}, {@code BOOK_DEPTH}, and {@code METRICS}
 * snapshots into a bounded lock-free Agrona MPSC queue without blocking. If outbound
 * network consumption lags, stale messages are dropped immediately rather than stalling
 * the matching engine.
 */
public class MarketDataPublisher implements AutoCloseable {

    public static final int DEFAULT_QUEUE_CAPACITY = 4096;
    public static final int DEFAULT_DEPTH_LEVELS = 10;
    private static final int DRAIN_BATCH_LIMIT = 512;

    private enum EventKind {
        TRADE,
        BOOK_DEPTH,
        METRICS
    }

    private static final class MarketDataEvent {
        final EventKind kind;
        final String symbol;
        final long tradeId;
        final long buyOrderId;
        final long sellOrderId;
        final int price;
        final int quantity;
        final long timestamp;

        final int bestBid;
        final int bestAsk;
        final int bidDepth;
        final int askDepth;
        final int[] bidPrices;
        final int[] bidQtys;
        final int[] bidCounts;
        final int bidLevels;
        final int[] askPrices;
        final int[] askQtys;
        final int[] askCounts;
        final int askLevels;

        final long totalOrders;
        final long totalTrades;
        final long droppedMarketData;
        final int connectedClients;
        final long p50LatencyNs;
        final long p99LatencyNs;
        final long p999LatencyNs;

        // Constructor for TRADE
        MarketDataEvent(String symbol, Trade trade) {
            this.kind = EventKind.TRADE;
            this.symbol = symbol;
            this.tradeId = trade.getTradeId();
            this.buyOrderId = trade.getBuyOrderId();
            this.sellOrderId = trade.getSellOrderId();
            this.price = trade.getPrice();
            this.quantity = trade.getQuantity();
            this.timestamp = trade.getTimestamp();
            this.bestBid = -1;
            this.bestAsk = -1;
            this.bidDepth = 0;
            this.askDepth = 0;
            this.bidPrices = null;
            this.bidQtys = null;
            this.bidCounts = null;
            this.bidLevels = 0;
            this.askPrices = null;
            this.askQtys = null;
            this.askCounts = null;
            this.askLevels = 0;
            this.totalOrders = 0;
            this.totalTrades = 0;
            this.droppedMarketData = 0;
            this.connectedClients = 0;
            this.p50LatencyNs = 0;
            this.p99LatencyNs = 0;
            this.p999LatencyNs = 0;
        }

        // Constructor for BOOK_DEPTH
        MarketDataEvent(String symbol,
                        int bestBid, int bestAsk, int bidDepth, int askDepth,
                        int[] bidPrices, int[] bidQtys, int[] bidCounts, int bidLevels,
                        int[] askPrices, int[] askQtys, int[] askCounts, int askLevels,
                        long timestamp) {
            this.kind = EventKind.BOOK_DEPTH;
            this.symbol = symbol;
            this.tradeId = 0;
            this.buyOrderId = 0;
            this.sellOrderId = 0;
            this.price = 0;
            this.quantity = 0;
            this.timestamp = timestamp;
            this.bestBid = bestBid;
            this.bestAsk = bestAsk;
            this.bidDepth = bidDepth;
            this.askDepth = askDepth;
            this.bidPrices = bidPrices;
            this.bidQtys = bidQtys;
            this.bidCounts = bidCounts;
            this.bidLevels = bidLevels;
            this.askPrices = askPrices;
            this.askQtys = askQtys;
            this.askCounts = askCounts;
            this.askLevels = askLevels;
            this.totalOrders = 0;
            this.totalTrades = 0;
            this.droppedMarketData = 0;
            this.connectedClients = 0;
            this.p50LatencyNs = 0;
            this.p99LatencyNs = 0;
            this.p999LatencyNs = 0;
        }

        // Constructor for METRICS
        MarketDataEvent(long totalOrders, long totalTrades, long droppedMarketData, int connectedClients,
                        long p50LatencyNs, long p99LatencyNs, long p999LatencyNs, long timestamp) {
            this.kind = EventKind.METRICS;
            this.symbol = null;
            this.tradeId = 0;
            this.buyOrderId = 0;
            this.sellOrderId = 0;
            this.price = 0;
            this.quantity = 0;
            this.timestamp = timestamp;
            this.bestBid = -1;
            this.bestAsk = -1;
            this.bidDepth = 0;
            this.askDepth = 0;
            this.bidPrices = null;
            this.bidQtys = null;
            this.bidCounts = null;
            this.bidLevels = 0;
            this.askPrices = null;
            this.askQtys = null;
            this.askCounts = null;
            this.askLevels = 0;
            this.totalOrders = totalOrders;
            this.totalTrades = totalTrades;
            this.droppedMarketData = droppedMarketData;
            this.connectedClients = connectedClients;
            this.p50LatencyNs = p50LatencyNs;
            this.p99LatencyNs = p99LatencyNs;
            this.p999LatencyNs = p999LatencyNs;
        }
    }

    private final MarketDataWebSocketServer webSocketServer;
    private final ManyToOneConcurrentArrayQueue<MarketDataEvent> queue;
    private final Consumer<MarketDataEvent> drainConsumer;
    private final StringBuilder jsonBuilder = new StringBuilder(1024);

    private final AtomicLong droppedQueueEvents = new AtomicLong(0);
    private final AtomicLong publishedTradeEvents = new AtomicLong(0);
    private final AtomicLong publishedDepthEvents = new AtomicLong(0);

    private volatile boolean running;
    private Thread publisherThread;

    public MarketDataPublisher(MarketDataWebSocketServer webSocketServer) {
        this(webSocketServer, DEFAULT_QUEUE_CAPACITY);
    }

    public MarketDataPublisher(MarketDataWebSocketServer webSocketServer, int queueCapacity) {
        this.webSocketServer = Objects.requireNonNull(webSocketServer, "webSocketServer cannot be null");
        this.queue = new ManyToOneConcurrentArrayQueue<>(queueCapacity);
        this.drainConsumer = this::processAndBroadcast;
    }

    public synchronized void start() {
        if (running) {
            return;
        }
        running = true;
        publisherThread = new Thread(this::publishLoop, "market-data-publisher");
        publisherThread.setDaemon(true);
        publisherThread.start();
    }

    /**
     * Non-blocking trade publication. Drops message if queue is full.
     */
    public boolean offerTrade(String symbol, Trade trade) {
        if (!running) {
            return false;
        }
        if (queue.offer(new MarketDataEvent(symbol, trade))) {
            return true;
        }
        droppedQueueEvents.incrementAndGet();
        return false;
    }

    /**
     * Captures a lightweight L2 depth snapshot from {@link OrderBook} and offers it
     * non-blockingly. Drops stale snapshot if queue is full.
     */
    public boolean offerBookDepth(OrderBook book) {
        return offerBookDepth(book, DEFAULT_DEPTH_LEVELS);
    }

    public boolean offerBookDepth(OrderBook book, int maxLevels) {
        if (!running || book == null) {
            return false;
        }
        List<PriceLevel> bids = book.getBidLevels(maxLevels);
        List<PriceLevel> asks = book.getAskLevels(maxLevels);

        int bidLen = bids.size();
        int[] bidPrices = new int[bidLen];
        int[] bidQtys = new int[bidLen];
        int[] bidCounts = new int[bidLen];
        for (int i = 0; i < bidLen; i++) {
            PriceLevel lvl = bids.get(i);
            bidPrices[i] = lvl.getPrice();
            bidQtys[i] = lvl.getTotalQuantity();
            bidCounts[i] = lvl.getOrderCount();
        }

        int askLen = asks.size();
        int[] askPrices = new int[askLen];
        int[] askQtys = new int[askLen];
        int[] askCounts = new int[askLen];
        for (int i = 0; i < askLen; i++) {
            PriceLevel lvl = asks.get(i);
            askPrices[i] = lvl.getPrice();
            askQtys[i] = lvl.getTotalQuantity();
            askCounts[i] = lvl.getOrderCount();
        }

        MarketDataEvent event = new MarketDataEvent(
                book.getInstrumentId(),
                book.bestBid(),
                book.bestAsk(),
                book.getBidDepth(),
                book.getAskDepth(),
                bidPrices, bidQtys, bidCounts, bidLen,
                askPrices, askQtys, askCounts, askLen,
                System.currentTimeMillis()
        );
        if (queue.offer(event)) {
            return true;
        }
        droppedQueueEvents.incrementAndGet();
        return false;
    }

    /**
     * Non-blocking metrics publication.
     */
    public boolean offerMetrics(long totalOrders, long totalTrades) {
        return offerMetrics(totalOrders, totalTrades, 0L, 0L, 0L);
    }

    /**
     * Non-blocking metrics publication including live HdrHistogram latency percentiles.
     */
    public boolean offerMetrics(long totalOrders, long totalTrades,
                                long p50LatencyNs, long p99LatencyNs, long p999LatencyNs) {
        if (!running) {
            return false;
        }
        long droppedTotal = getTotalDroppedCount();
        int clients = webSocketServer.getConnectedClientCount();
        if (queue.offer(new MarketDataEvent(totalOrders, totalTrades, droppedTotal, clients,
                p50LatencyNs, p99LatencyNs, p999LatencyNs, System.currentTimeMillis()))) {
            return true;
        }
        droppedQueueEvents.incrementAndGet();
        return false;
    }

    private void publishLoop() {
        while (running || !queue.isEmpty()) {
            int drained = queue.drain(drainConsumer, DRAIN_BATCH_LIMIT);
            if (drained == 0) {
                try {
                    Thread.sleep(1);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
    }

    private void processAndBroadcast(MarketDataEvent event) {
        String json = formatJson(event);
        webSocketServer.broadcast(json);
        if (event.kind == EventKind.TRADE) {
            publishedTradeEvents.incrementAndGet();
        } else if (event.kind == EventKind.BOOK_DEPTH) {
            publishedDepthEvents.incrementAndGet();
        }
    }

    private String formatJson(MarketDataEvent event) {
        jsonBuilder.setLength(0);
        switch (event.kind) {
            case TRADE -> {
                jsonBuilder.append("{\"type\":\"TRADE\",\"symbol\":\"").append(event.symbol)
                        .append("\",\"tradeId\":").append(event.tradeId)
                        .append(",\"buyOrderId\":").append(event.buyOrderId)
                        .append(",\"sellOrderId\":").append(event.sellOrderId)
                        .append(",\"price\":").append(event.price)
                        .append(",\"quantity\":").append(event.quantity)
                        .append(",\"timestamp\":").append(event.timestamp)
                        .append('}');
            }
            case BOOK_DEPTH -> {
                int spread = (event.bestBid > 0 && event.bestAsk > 0) ? (event.bestAsk - event.bestBid) : -1;
                jsonBuilder.append("{\"type\":\"BOOK_DEPTH\",\"symbol\":\"").append(event.symbol)
                        .append("\",\"bestBid\":").append(event.bestBid)
                        .append(",\"bestAsk\":").append(event.bestAsk)
                        .append(",\"spread\":").append(spread)
                        .append(",\"bidDepth\":").append(event.bidDepth)
                        .append(",\"askDepth\":").append(event.askDepth)
                        .append(",\"bids\":");
                appendLevels(jsonBuilder, event.bidPrices, event.bidQtys, event.bidCounts, event.bidLevels);
                jsonBuilder.append(",\"asks\":");
                appendLevels(jsonBuilder, event.askPrices, event.askQtys, event.askCounts, event.askLevels);
                jsonBuilder.append(",\"timestamp\":").append(event.timestamp).append('}');
            }
            case METRICS -> {
                jsonBuilder.append("{\"type\":\"METRICS\",\"totalOrders\":").append(event.totalOrders)
                        .append(",\"totalTrades\":").append(event.totalTrades)
                        .append(",\"droppedMarketDataFrames\":").append(event.droppedMarketData)
                        .append(",\"connectedClients\":").append(event.connectedClients)
                        .append(",\"p50LatencyNs\":").append(event.p50LatencyNs)
                        .append(",\"p99LatencyNs\":").append(event.p99LatencyNs)
                        .append(",\"p999LatencyNs\":").append(event.p999LatencyNs)
                        .append(",\"timestamp\":").append(event.timestamp)
                        .append('}');
            }
        }
        return jsonBuilder.toString();
    }

    private static void appendLevels(StringBuilder sb, int[] prices, int[] qtys, int[] counts, int len) {
        sb.append('[');
        for (int i = 0; i < len; i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append('[').append(prices[i]).append(',').append(qtys[i]).append(',').append(counts[i]).append(']');
        }
        sb.append(']');
    }

    @Override
    public synchronized void close() {
        if (!running && publisherThread == null) {
            return;
        }
        running = false;
        Thread thread = publisherThread;
        publisherThread = null;
        if (thread != null) {
            thread.interrupt();
            try {
                thread.join(3000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    public long getDroppedQueueEvents() {
        return droppedQueueEvents.get();
    }

    public long getTotalDroppedCount() {
        return droppedQueueEvents.get() + webSocketServer.getDroppedClientFrameCount();
    }

    public long getPublishedTradeEvents() {
        return publishedTradeEvents.get();
    }

    public long getPublishedDepthEvents() {
        return publishedDepthEvents.get();
    }

    public MarketDataWebSocketServer getWebSocketServer() {
        return webSocketServer;
    }
}
