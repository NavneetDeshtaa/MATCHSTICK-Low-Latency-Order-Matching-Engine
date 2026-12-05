package com.matchstick.orderbook.benchmark;

import com.matchstick.orderbook.engine.MatchingEngine;
import com.matchstick.orderbook.engine.OrderBook;
import com.matchstick.orderbook.engine.OrderLifecycleListener;
import com.matchstick.orderbook.engine.TradeListener;
import com.matchstick.orderbook.gateway.FixMessageParser;
import com.matchstick.orderbook.gateway.MarketDataWebSocketServer;
import com.matchstick.orderbook.gateway.ParsedFixMessage;
import com.matchstick.orderbook.model.Order;
import com.matchstick.orderbook.model.Side;
import com.matchstick.orderbook.persistence.PartitionRecovery;
import com.matchstick.orderbook.persistence.RecoveryResult;
import com.matchstick.orderbook.persistence.SnapshotManager;
import com.matchstick.orderbook.pipeline.DisruptorEventProcessor;
import com.matchstick.orderbook.pipeline.EnginePartition;
import com.matchstick.orderbook.pipeline.IngressPublisher;
import com.matchstick.orderbook.pool.SequenceGenerator;
import com.matchstick.orderbook.pool.TradePool;
import com.sun.management.ThreadMXBean;
import org.HdrHistogram.Histogram;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * End-to-end latency, throughput, and allocation benchmark across Phases 1–5
 * powered by fixed-memory {@link Histogram} (HdrHistogram).
 */
public class MatchstickBenchmark {

    private static final long MAX_HIST_NS = 60_000_000_000L; // 60 seconds
    private static final int HIST_SIG_FIGS = 3;
    private static final ThreadMXBean THREAD_MX_BEAN = (ThreadMXBean) ManagementFactory.getThreadMXBean();

    static {
        if (THREAD_MX_BEAN.isThreadAllocatedMemorySupported()) {
            THREAD_MX_BEAN.setThreadAllocatedMemoryEnabled(true);
        }
    }

    public static void main(String[] args) throws Exception {
        System.out.println("=================================================================");
        System.out.println(" MATCHSTICK EXCHANGE BENCHMARK [HdrHistogram] (Java " + System.getProperty("java.version")
                + ", CPUs=" + Runtime.getRuntime().availableProcessors() + ")");
        System.out.println("=================================================================");

        benchmarkPhase1OrderBook();
        benchmarkPhase2MatchingEngine();
        benchmarkMutexVsDisruptorPipeline();
        benchmarkPhase4PersistenceAndRecovery();
        benchmarkPhase5FixParserAndWebSocket();

        System.out.println("=================================================================");
    }

    private static Histogram newHistogram() {
        return new Histogram(1L, MAX_HIST_NS, HIST_SIG_FIGS);
    }

    private static void recordNs(Histogram hist, long elapsedNs) {
        long clamped = elapsedNs < 0L ? 0L : Math.min(elapsedNs, MAX_HIST_NS);
        hist.recordValue(clamped);
    }

    private static void benchmarkPhase1OrderBook() {
        OrderBook book = new OrderBook("AAPL");
        final int warmup = 50_000;
        final int samples = 200_000;
        Order[] orders = new Order[samples];
        for (int i = 0; i < samples; i++) {
            Side side = (i % 2 == 0) ? Side.BUY : Side.SELL;
            int price = (side == Side.BUY) ? 9900 + (i % 50) : 10100 + (i % 50);
            orders[i] = new Order(i + 1L, price, 10, i, side, "AAPL");
        }

        // Warmup
        for (int i = 0; i < warmup; i++) {
            Order o = orders[i % samples];
            book.addOrder(o);
            book.cancelOrder(o.getOrderId());
        }

        Histogram addHist = newHistogram();
        Histogram cancelHist = newHistogram();

        long totalStart = System.nanoTime();
        for (int i = 0; i < samples; i++) {
            Order o = orders[i];
            long t0 = System.nanoTime();
            book.addOrder(o);
            long t1 = System.nanoTime();
            recordNs(addHist, t1 - t0);
        }
        long addElapsed = System.nanoTime() - totalStart;

        long cancelStart = System.nanoTime();
        for (int i = 0; i < samples; i++) {
            long id = orders[i].getOrderId();
            long t0 = System.nanoTime();
            book.cancelOrder(id);
            long t1 = System.nanoTime();
            recordNs(cancelHist, t1 - t0);
        }
        long cancelElapsed = System.nanoTime() - cancelStart;

        printStats("Phase 1: OrderBook.addOrder()", addHist, addElapsed);
        printStats("Phase 1: OrderBook.cancelOrder() [O(1)]", cancelHist, cancelElapsed);
    }

    private static void benchmarkPhase2MatchingEngine() {
        final long[] tradeCounter = new long[1];
        MatchingEngine engine = new MatchingEngine(
                new OrderBook("AAPL"),
                new TradePool(4096),
                new SequenceGenerator(),
                trade -> tradeCounter[0]++,
                OrderLifecycleListener.NO_OP
        );

        Order maker = new Order();
        Order taker = new Order();
        final int warmup = 50_000;
        final int samples = 200_000;

        for (int i = 0; i < warmup; i++) {
            long id = i * 2L + 1L;
            maker.reset(id, 10000, 10, i, Side.SELL, "AAPL");
            taker.reset(id + 1, 10000, 10, i, Side.BUY, "AAPL");
            engine.onNewOrder(maker);
            engine.onNewOrder(taker);
        }

        Histogram matchHist = newHistogram();
        long tid = Thread.currentThread().getId();
        long matchAllocTotal = 0L;
        long start = System.nanoTime();

        for (int i = 0; i < samples; i++) {
            long id = 1_000_000L + i * 2L;
            maker.reset(id, 10000, 10, i, Side.SELL, "AAPL");
            taker.reset(id + 1, 10000, 10, i, Side.BUY, "AAPL");
            engine.onNewOrder(maker);

            long b0 = THREAD_MX_BEAN.getThreadAllocatedBytes(tid);
            long t0 = System.nanoTime();
            engine.onNewOrder(taker);
            long t1 = System.nanoTime();
            long b1 = THREAD_MX_BEAN.getThreadAllocatedBytes(tid);
            recordNs(matchHist, t1 - t0);
            matchAllocTotal += (b1 - b0);
        }

        long elapsed = System.nanoTime() - start;

        printStats("Phase 2: MatchingEngine.onNewOrder() [Cross & Fill]", matchHist, elapsed);
        System.out.printf("   -> Hot-path matching heap allocation across %,d matches: %d bytes (%.2f B/match)%n",
                samples, matchAllocTotal, (double) matchAllocTotal / samples);
    }

    private static void benchmarkMutexVsDisruptorPipeline() throws InterruptedException {
        // A. Synchronized Mutex Contention (16 threads, 400k orders)
        final int mutexThreads = 16;
        final int mutexPerThread = 25_000; // 400,000 total
        MatchingEngine lockedEngine = new MatchingEngine("AAPL");
        Object lock = new Object();
        Histogram[] threadHists = new Histogram[mutexThreads];
        for (int t = 0; t < mutexThreads; t++) {
            threadHists[t] = newHistogram();
        }

        ExecutorService pool = Executors.newFixedThreadPool(mutexThreads);
        CountDownLatch start1 = new CountDownLatch(1);
        CountDownLatch done1 = new CountDownLatch(mutexThreads);

        for (int t = 0; t < mutexThreads; t++) {
            final int tid = t;
            pool.submit(() -> {
                try {
                    start1.await();
                    Histogram localHist = threadHists[tid];
                    long base = (long) tid * mutexPerThread + 1L;
                    for (int i = 0; i < mutexPerThread; i++) {
                        Side side = ((i + tid) % 2 == 0) ? Side.BUY : Side.SELL;
                        int price = (side == Side.BUY) ? 10005 : 10000;
                        Order o = new Order(base + i, price, 10, base + i, side, "AAPL");
                        long t0 = System.nanoTime();
                        synchronized (lock) {
                            lockedEngine.onNewOrder(o);
                        }
                        recordNs(localHist, System.nanoTime() - t0);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    done1.countDown();
                }
            });
        }
        long mutexStart = System.nanoTime();
        start1.countDown();
        done1.await(30, TimeUnit.SECONDS);
        long mutexElapsed = System.nanoTime() - mutexStart;
        pool.shutdownNow();

        Histogram mergedMutex = newHistogram();
        for (Histogram h : threadHists) {
            mergedMutex.add(h);
        }
        printStats("Phase 2 Contention: Synchronized Lock (16 threads, 400k)", mergedMutex, mutexElapsed);

        // B. Phase 3 Lock-Free Disruptor Pipeline (8 producer threads, 400k orders)
        final int prodThreads = 8;
        final int prodPerThread = 50_000; // 400,000 total
        final int totalDisruptor = prodThreads * prodPerThread;

        EnginePartition partition = new EnginePartition(
                "AAPL", TradeListener.NO_OP, OrderLifecycleListener.NO_OP, 65_536, 65_536);
        partition.start();

        for (int i = 1; i <= 10_000; i++) {
            partition.submitNewOrder(new Order(i, 10000, 10, System.nanoTime(),
                    (i % 2 == 0) ? Side.BUY : Side.SELL, "AAPL"));
        }
        partition.awaitProcessed(10_000L, 5_000);

        ExecutorService prodPool = Executors.newFixedThreadPool(prodThreads);
        CountDownLatch start2 = new CountDownLatch(1);
        CountDownLatch done2 = new CountDownLatch(prodThreads);

        for (int t = 0; t < prodThreads; t++) {
            final int tid = t;
            prodPool.submit(() -> {
                try {
                    start2.await();
                    long base = 100_000L + (long) tid * prodPerThread;
                    for (int i = 0; i < prodPerThread; i++) {
                        Side side = ((i + tid) % 2 == 0) ? Side.BUY : Side.SELL;
                        partition.submitNewOrder(new Order(base + i, 10000, 10, System.nanoTime(), side, "AAPL"));
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    done2.countDown();
                }
            });
        }

        long pipeStart = System.nanoTime();
        start2.countDown();
        done2.await(30, TimeUnit.SECONDS);
        partition.awaitProcessed(10_000L + totalDisruptor, 10_000);
        long pipeElapsed = System.nanoTime() - pipeStart;
        prodPool.shutdownNow();
        partition.shutdown();

        System.out.printf("Phase 3: Disruptor Burst Throughput (8 threads, %,d orders): %,.0f ops/sec (%.2f ms)%n",
                totalDisruptor, totalDisruptor / (pipeElapsed / 1e9), pipeElapsed / 1e6);

        // C. Uncongested Paced Pipeline Hop Latency (submit -> Disruptor -> MatchingEngine)
        final int pacedSamples = 10_000;
        Histogram pacedHist = newHistogram();
        AtomicInteger pacedCount = new AtomicInteger(0);

        EnginePartition pacedPartition = new EnginePartition(
                "AAPL",
                TradeListener.NO_OP,
                new OrderLifecycleListener() {
                    @Override
                    public void onOrderFullyFilled(Order order) {
                        if (order.getSide() == Side.BUY && pacedCount.getAndIncrement() >= 5_000) {
                            recordNs(pacedHist, System.nanoTime() - order.getTimestamp());
                        }
                    }
                },
                65_536,
                65_536
        );
        pacedPartition.start();
        for (int i = 1; i <= 5_000; i++) {
            pacedPartition.submitNewOrder(new Order(i * 2L - 1, 10000, 10, System.nanoTime(), Side.SELL, "AAPL"));
            pacedPartition.submitNewOrder(new Order(i * 2L, 10000, 10, System.nanoTime(), Side.BUY, "AAPL"));
        }
        pacedPartition.awaitProcessed(10_000L, 5_000);

        long pacedStart = System.nanoTime();
        for (int i = 0; i < pacedSamples; i++) {
            long base = 100_000L + i * 2L;
            pacedPartition.submitNewOrder(new Order(base, 10000, 10, System.nanoTime(), Side.SELL, "AAPL"));
            pacedPartition.awaitProcessed(10_000L + i * 2L + 1L, 5_000);
            pacedPartition.submitNewOrder(new Order(base + 1, 10000, 10, System.nanoTime(), Side.BUY, "AAPL"));
            pacedPartition.awaitProcessed(10_000L + i * 2L + 2L, 5_000);
        }
        long pacedElapsed = System.nanoTime() - pacedStart;
        pacedPartition.shutdown();

        printStats("Phase 3: Disruptor Uncongested Hop Latency", pacedHist, pacedElapsed);
    }

    private static void benchmarkPhase4PersistenceAndRecovery() throws IOException {
        Path tempDir = Files.createTempDirectory("matchstick-bench-");
        try {
            final int totalOrders = 50_000;
            EnginePartition partition = new EnginePartition(
                    "AAPL",
                    TradeListener.NO_OP,
                    OrderLifecycleListener.NO_OP,
                    IngressPublisher.DEFAULT_QUEUE_CAPACITY,
                    DisruptorEventProcessor.DEFAULT_RING_BUFFER_SIZE,
                    tempDir,
                    0L
            );
            partition.start();

            long walStart = System.nanoTime();
            for (int i = 1; i <= totalOrders; i++) {
                Side side = (i % 2 == 0) ? Side.BUY : Side.SELL;
                int price = (i % 5 == 0)
                        ? ((side == Side.BUY) ? 10200 : 9800)
                        : ((side == Side.BUY) ? 9800 + (i % 20) : 10100 + (i % 20));
                partition.submitNewOrder(new Order(i, price, 10, 1_000_000L + i, side, "AAPL"));
            }
            partition.awaitProcessed(totalOrders, 15_000);
            partition.getEventLog().awaitLoggedEvents(totalOrders, 15_000);
            long walElapsed = System.nanoTime() - walStart;

            long snapStart = System.nanoTime();
            SnapshotManager sm = partition.getSnapshotManager();
            sm.saveSnapshot(partition.getOrderBook(), totalOrders, partition.getMatchingEngine().getSequenceGenerator());
            long snapElapsed = System.nanoTime() - snapStart;

            int restingBefore = partition.getOrderBook().getOrderCount();
            long eventsBytes = Files.size(tempDir.resolve("events.bin"));
            long snapBytes = Files.size(tempDir.resolve("snapshot.bin"));
            partition.shutdown();

            Files.deleteIfExists(tempDir.resolve("snapshot.bin"));
            long recStart = System.nanoTime();
            RecoveryResult recovered = new PartitionRecovery("AAPL", tempDir).recover();
            long recElapsed = System.nanoTime() - recStart;

            System.out.printf("Phase 4: Pipeline + Async Binary WAL (%,d events): %,.0f events/sec (%.2f ms, events.bin=%,d bytes)%n",
                    totalOrders, totalOrders / (walElapsed / 1e9), walElapsed / 1e6, eventsBytes);
            System.out.printf("Phase 4: Atomic Snapshot (%,d resting orders): %.2f ms (snapshot.bin=%,d bytes)%n",
                    restingBefore, snapElapsed / 1e6, snapBytes);
            System.out.printf("Phase 4: Cold Replay Recovery (%,d events): %.2f ms (%,.0f events/sec, restored=%d orders)%n",
                    recovered.replayedEventCount(), recElapsed / 1e6,
                    recovered.replayedEventCount() / (recElapsed / 1e9),
                    recovered.matchingEngine().getOrderBook().getOrderCount());
        } finally {
            try (var stream = Files.walk(tempDir)) {
                stream.sorted(Comparator.reverseOrder()).forEach(p -> {
                    try {
                        Files.deleteIfExists(p);
                    } catch (IOException ignored) {
                    }
                });
            }
        }
    }

    private static void benchmarkPhase5FixParserAndWebSocket() {
        FixMessageParser parser = new FixMessageParser();
        ParsedFixMessage msg = new ParsedFixMessage();
        String sampleFix = "35=D|11=1001|55=AAPL|44=15000|38=100|54=1";

        for (int i = 0; i < 50_000; i++) {
            parser.parse(sampleFix, msg);
        }

        final int samples = 500_000;
        Histogram parseHist = newHistogram();
        long tid = Thread.currentThread().getId();
        long bytesBefore = THREAD_MX_BEAN.getThreadAllocatedBytes(tid);
        long start = System.nanoTime();

        for (int i = 0; i < samples; i++) {
            long t0 = System.nanoTime();
            parser.parse(sampleFix, msg);
            recordNs(parseHist, System.nanoTime() - t0);
        }

        long elapsed = System.nanoTime() - start;
        long allocBytes = THREAD_MX_BEAN.getThreadAllocatedBytes(tid) - bytesBefore;

        printStats("Phase 5: FixMessageParser.parse()", parseHist, elapsed);
        System.out.printf("   -> Heap allocation across %,d FIX parses: %d bytes%n", samples, allocBytes);

        try (MarketDataWebSocketServer ws = new MarketDataWebSocketServer(0, 64, 0)) {
            ws.start();
            String json = "{\"type\":\"TRADE\",\"symbol\":\"AAPL\",\"tradeId\":1,\"price\":15000,\"quantity\":100}";
            long wsStart = System.nanoTime();
            for (int i = 0; i < 100_000; i++) {
                ws.broadcast(json);
            }
            long wsElapsed = System.nanoTime() - wsStart;
            System.out.printf("Phase 5: MarketDataWebSocketServer.broadcast() (100k frames): %,.0f frames/sec (%.2f ms)%n",
                    100_000 / (wsElapsed / 1e9), wsElapsed / 1e6);
        }
    }

    private static void printStats(String name, Histogram histogram, long totalElapsedNs) {
        long count = histogram.getTotalCount();
        long p50 = histogram.getValueAtPercentile(50.0);
        long p95 = histogram.getValueAtPercentile(95.0);
        long p99 = histogram.getValueAtPercentile(99.0);
        long p999 = histogram.getValueAtPercentile(99.9);
        long max = histogram.getMaxValue();
        double throughput = count / (totalElapsedNs / 1e9);

        System.out.printf("%-56s | %,11.0f ops/s | p50=%6d ns | p95=%6d ns | p99=%7d ns | p99.9=%8d ns | max=%10d ns%n",
                name, throughput, p50, p95, p99, p999, max);
    }
}
