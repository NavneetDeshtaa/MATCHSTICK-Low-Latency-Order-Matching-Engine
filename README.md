# Matchstick — Low-Latency Limit Order Book & Financial Exchange Engine

Matchstick is a Java 17 in-memory Limit Order Book (LOB), deterministic matching engine, lock-free concurrency pipeline, binary event-sourced persistence layer, FIX 4.2 gateway, and real-time L2 WebSocket trading terminal built across 5 progressive phases.

---

## Architecture Overview

```
External Clients (FIX 4.2 TCP / HTTP REST / Browser UI / Traffic Simulator)
   │
   ▼
MatchstickDemoServer (Port 8080: HTTP + Raw TCP FIX)
   │
   ├──► FixGateway + FixMessageParser (Single-pass, zero-alloc FIX 4.2 parser -> 35=8 acks)
   │
   ▼
OrderRouter (Shared-nothing routing by instrumentId: AAPL, BTC, ...)
   │
   ▼  [Agrona ManyToOneConcurrentArrayQueue (65,536 slots, spin backpressure)]
IngressPublisher (Single-Writer Thread: ingress-publisher-<symbol>)
   │
   ▼  [LMAX Disruptor RingBuffer (65,536 slots, ProducerType.SINGLE, BusySpinWaitStrategy)]
MatchingEventHandler (Consumer Thread: matching-engine-<symbol>)
   │
   ▼
MatchingEngine + OrderBook (Price-Time Priority, Maker Price Improvement, TradePool)
   │
   ├──► FixGateway Listeners     ──► 35=8|150=2 (Fill), 150=4 (Cancel), 150=8 (Reject)
   ├──► AsyncFileEventLog (WAL)  ──► [event-log-writer-<symbol>] ──► events.bin / trades.bin
   ├──► SnapshotManager          ──► snapshot.bin.tmp ──(atomic rename)──► snapshot.bin
   └──► MarketDataPublisher      ──► [market-data-publisher]
                                        └──► MarketDataWebSocketServer (Port 8081)
                                                └──► Browser L2 Dashboard (60 FPS UI)
```

---

## 5-Phase Implementation Breakdown

### Phase 1: In-Memory Limit Order Book (`engine`, `model`)
- **Price-Time Priority (FIFO):**
  - `bids` ladder: `Int2ObjectRBTreeMap<PriceLevel>` sorted descending (`IntComparators.OPPOSITE_COMPARATOR`).
  - `asks` ladder: `Int2ObjectRBTreeMap<PriceLevel>` sorted ascending (`IntComparators.NATURAL_COMPARATOR`).
  - `PriceLevel`: intrusive doubly-linked FIFO queue (`head` ↔ `tail`) tracking `totalQuantity` and `orderCount`.
- **O(1) Direct Cancellation & Zero-Boxing Index:**
  - `orderIndex`: Fastutil `Long2ObjectOpenHashMap<OrderRef>` mapping primitive `long orderId -> OrderRef`.
  - `OrderRef` holds direct `prev`, `next`, and parent `PriceLevel` pointers for constant-time unlinking.
- **Fixed-Point Arithmetic:** Prices stored as `int` ticks/cents to avoid IEEE 754 floating-point rounding errors.

### Phase 2: Deterministic Matching Engine & Zero-GC Pooling (`engine`, `pool`)
- **Continuous Double Auction (`MatchingEngine`):**
  - `matchBuy()` / `matchSell()` cross against opposite-side best prices (`peekBestAskLevel()` / `peekBestBidLevel()`), executing at resting **maker prices** (price improvement) in strict FIFO order.
  - Unfilled remainder rests passively in `OrderBook`.
- **Allocation-Free Hot Path:**
  - `TradePool`: Pre-allocated circular ring (`4096` slots) of reusable `Trade` instances (`0` bytes/match on the hot path).
  - `SequenceGenerator`: Monotonic trade ID and event sequence counters.
  - `Order.reset(...)` / `Trade.reset(...)` for object reuse.
- **Strict Determinism:** Trade execution timestamps derive deterministically from incoming order timestamps rather than wall-clock reads during replay.

### Phase 3: Lock-Free Concurrency Pipeline (`pipeline`)
- **Ingress MPSC Queue (`IngressPublisher`):** Agrona `ManyToOneConcurrentArrayQueue` (`65,536` slots) with `Thread.onSpinWait()` backpressure so concurrent producer threads never drop orders.
- **Single-Writer Principle (`DisruptorEventProcessor`):** Dedicated `ingress-publisher-<symbol>` thread batch-drains the MPSC queue and publishes into an LMAX Disruptor `RingBuffer` (`65,536` slots, `ProducerType.SINGLE`, `BusySpinWaitStrategy`).
- **Shared-Nothing Partitioning (`EnginePartition`, `OrderRouter`):** Each instrument (`AAPL`, `BTC`, etc.) runs on its own isolated pipeline and threads.

### Phase 4: Lossless Event Sourcing, Binary Persistence & Crash Recovery (`persistence`)
- **Binary Serialization (`BinaryLogSerializer`):**
  - `events.bin`: Fixed-width **35-byte** records (`magic 0x4D | type | sequenceId | orderId | price | quantity | side | timestamp`).
  - `trades.bin`: Fixed-width **42-byte** records (`magic 0x4D | type | tradeId | buyOrderId | sellOrderId | price | quantity | timestamp`).
- **Lossless Async WAL (`AsyncFileEventLog`):** Non-blocking Agrona SPSC (`OneToOneConcurrentArrayQueue`) drained by a background `event-log-writer-<symbol>` thread flushing through **64KB direct `ByteBuffer`s** onto `FileChannel` (with `force(true)` on shutdown).
- **Atomic Checkpointing (`SnapshotManager`):** Serializes point-in-time `OrderBook` state and `SequenceGenerator` markers into `snapshot.bin.tmp`, then atomically renames to `snapshot.bin` (`ATOMIC_MOVE` + `REPLACE_EXISTING`).
- **Cold Crash Recovery & Verification (`PartitionRecovery`, `ReplayProcessor`):** Loads `snapshot.bin`, replays post-snapshot WAL events from `events.bin`, and verifies bit-for-bit trade equivalence against `trades.bin`.

> **Note on Persistence Configuration:** `MatchstickDemoServer` initializes partitions with `dataDirectory = null` so interactive high-rate simulator runs remain purely in memory. Pass a `Path dataDirectory` and `snapshotInterval` to `EnginePartition` to enable `events.bin`, `trades.bin`, and `snapshot.bin` persistence on disk.

### Phase 5: FIX 4.2 Gateway, Market Data WebSocket & Web Terminal (`gateway`, `server`, `resources/web`)
- **FIX 4.2 Parser & Gateway (`FixMessageParser`, `FixGateway`):**
  - Single-pass character scanner supporting pipe (`|`) and SOH (`\u0001`) delimiters with **0 heap allocations** (no regex, no `String.split`).
  - Supports `35=D` (New Order Single) and `35=F` (Order Cancel Request) across tags `11`, `41`, `55`, `44`, `38`, `54`.
  - Emits `35=8` Execution Reports: `150=0` (New), `150=2` (Fill), `150=4` (Cancelled), `150=6` (Pending Cancel), `150=8` (Rejected).
- **Non-Blocking Market Data & Live Telemetry (`MarketDataPublisher`, `MarketDataWebSocketServer`):**
  - Bounded Agrona MPSC queue formats `TRADE`, `BOOK_DEPTH` (top 10 bid/ask tiers), and `METRICS` (including live `HdrHistogram` `p50`/`p99`/`p99.9` pipeline hop latencies) JSON events.
  - Pure Java NIO RFC 6455 WebSocket server (`port 8081`) with per-client bounded outbound frame queues—slow/stalled TCP zero-window consumers have frames dropped instead of exhausting JVM heap.
- **Web Trading Terminal (`MatchstickDemoServer`, `src/main/resources/web/index.html`):**
  - Port `8080` serves both the interactive dark-themed L2 dashboard + REST API and raw pipe-delimited TCP FIX clients (`nc localhost 8080`).
  - Includes symbol switching (`AAPL`/`BTC`), live L2 depth bars, 60 FPS `requestAnimationFrame`-batched trade ticker, live `Ops/s` & `p50`/`p99` latency KPIs, manual order/FIX console, and a configurable traffic simulator (up to `500,000 orders/sec` with bounded rolling order cancellations).

---

## Core Data Structures

| Data Structure | Component | Purpose & Improvement |
| :--- | :--- | :--- |
| **`Int2ObjectRBTreeMap`** *(Fastutil)* | `OrderBook` | Sorted bid (descending) & ask (ascending) price ladders with zero `Integer` key boxing |
| **Intrusive Doubly-Linked List** (`PriceLevel` + `OrderRef`) | `PriceLevel`, `OrderRef` | Strict FIFO time priority + $O(1)$ mid-queue cancellations without `LinkedList` node wrappers |
| **`Long2ObjectOpenHashMap`** *(Fastutil)* | `OrderBook` | Primitive `long orderId -> OrderRef` index with zero `Long` boxing and cache-friendly open addressing |
| **Pre-Allocated Circular Ring (`Trade[]`)** | `TradePool` | Zero-GC trade reuse (`0.00 B/match` on the matching hot path) |
| **Agrona `ManyToOneConcurrentArrayQueue`** *(MPSC)* | `IngressPublisher`, `MarketDataPublisher` | Lock-free bounded multi-producer ingress (with spin-backpressure) & non-blocking market data fan-out |
| **Agrona `OneToOneConcurrentArrayQueue`** *(SPSC)* | `AsyncFileEventLog` | Zero-CAS single-writer queue decoupling matching from background disk WAL writes |
| **LMAX Disruptor `RingBuffer<OrderEvent>`** | `DisruptorEventProcessor` | Cache-padded `ProducerType.SINGLE`, `BusySpinWaitStrategy`, pre-allocated slots, and `endOfBatch` coalescing |
| **64KB Direct `ByteBuffer` (Off-Heap)** | `AsyncFileEventLog` | Sequential batch binary WAL flushing to `FileChannel` with zero JVM-to-native buffer copies |
| **Bounded `ArrayBlockingQueue<ByteBuffer>`** | `MarketDataWebSocketServer` | Per-client outbound frame cap (`64`) dropping frames for stalled TCP consumers to prevent OOM |
| **`SingleWriterRecorder` / `Histogram`** *(HdrHistogram)* | `MatchingEventHandler`, `MatchstickDemoServer`, `MatchstickBenchmark` | Wait-free, fixed-memory latency percentile tracking (`p50`, `p95`, `p99`, `p99.9`) |

---

## Project Structure

```text
pom.xml
src/
├── main/
│   ├── java/com/matchstick/orderbook/
│   │   ├── model/        Order.java, Side.java, Trade.java
│   │   ├── pool/         TradePool.java, SequenceGenerator.java
│   │   ├── engine/       OrderBook.java, PriceLevel.java, OrderRef.java,
│   │   │                 MatchingEngine.java, TradeListener.java,
│   │   │                 OrderLifecycleListener.java, CrossedBookException.java
│   │   ├── pipeline/     OrderEvent.java, OrderEventType.java, IngressCommand.java,
│   │   │                 IngressPublisher.java, DisruptorEventProcessor.java,
│   │   │                 MatchingEventHandler.java, EnginePartition.java, OrderRouter.java
│   │   ├── persistence/  BinaryLogSerializer.java, LoggedEventRecord.java,
│   │   │                 LoggedTradeRecord.java, AsyncFileEventLog.java,
│   │   │                 SnapshotData.java, SnapshotManager.java,
│   │   │                 PartitionRecovery.java, RecoveryResult.java,
│   │   │                 ReplayProcessor.java, ReplayDivergenceException.java
│   │   ├── gateway/      FixMessageParser.java, ParsedFixMessage.java,
│   │   │                 FixGateway.java, FixExecutionReportListener.java,
│   │   │                 MarketDataPublisher.java, MarketDataWebSocketServer.java
│   │   └── server/       MatchstickDemoServer.java
│   └── resources/web/
│       └── index.html
└── test/java/com/matchstick/orderbook/
    ├── model/            ModelTest.java
    ├── pool/             TradePoolAndSequenceTest.java
    ├── engine/           PriceLevelTest.java, OrderBookTest.java, MatchingEngineTest.java,
    │                     Phase1FailureModesTest.java, Phase2FailureModesTest.java
    ├── pipeline/         DisruptorPipelineTest.java, Phase3FailureModesTest.java,
    │                     VolatileCrashProcessRunner.java
    ├── persistence/      PersistenceAndRecoveryTest.java, Phase4FailureModesTest.java
    ├── gateway/          FixGatewayAndParserTest.java, Phase5FailureModesTest.java
    └── benchmark/        MatchstickBenchmark.java
```

---

## Tech Stack & Dependencies

- **Java 17** (OpenJDK 17) + **Maven 3.9+**
- **Fastutil `8.5.13`** (`Int2ObjectRBTreeMap`, `Long2ObjectOpenHashMap`)
- **Agrona `1.21.2`** (`ManyToOneConcurrentArrayQueue`, `OneToOneConcurrentArrayQueue`)
- **LMAX Disruptor `4.0.0`** (`ProducerType.SINGLE`, `BusySpinWaitStrategy`)
- **HdrHistogram `2.2.2`** (`SingleWriterRecorder`, `Histogram` for lock-free latency percentiles)
- **JUnit Jupiter `5.10.2`** & **AssertJ `3.25.3`** (testing)

---

## Getting Started

### 1. Run the Full Test Suite (42 Tests)
Includes unit tests, zero-allocation assertions, crash recovery tests, and all 10 phase failure-mode demonstrations:
```bash
mvn clean test
```

### 2. Run the Live Exchange Server & Web Terminal
Build the runtime classpath and launch `MatchstickDemoServer`:

**Windows (PowerShell):**
```powershell
mvn -q compile dependency:build-classpath "-Dmdep.outputFile=target/cp.txt"
$cp = "target/classes;" + (Get-Content target/cp.txt -Raw).Trim()
java -cp $cp com.matchstick.orderbook.server.MatchstickDemoServer
```

**Linux / macOS (Bash):**
```bash
mvn -q compile dependency:build-classpath -Dmdep.outputFile=target/cp.txt
java -cp "target/classes:$(cat target/cp.txt)" com.matchstick.orderbook.server.MatchstickDemoServer
```

Once started:
- **Web Trading Terminal:** `http://localhost:8080`
- **WebSocket Market Data Feed:** `ws://localhost:8081`

### 3. Run the Benchmark Suite
```powershell
mvn -q test-compile
$cp = "target/test-classes;target/classes;" + (Get-Content target/cp.txt -Raw).Trim()
java -cp $cp com.matchstick.orderbook.benchmark.MatchstickBenchmark
```

---

## Sending Orders & Testing Endpoints

### Raw FIX 4.2 over TCP (Port `8080`)
```bash
# Submit resting BUY limit order (100 @ $150.00) -> returns 35=8|150=0...
echo "35=D|11=1001|55=AAPL|44=15000|38=100|54=1" | nc localhost 8080

# Submit crossing SELL limit order (100 @ $150.00) -> triggers fill (150=2) & TRADE WS frame
echo "35=D|11=1002|55=AAPL|44=15000|38=100|54=2" | nc localhost 8080

# Send malformed FIX message (missing tag 44, invalid side 54=9) -> returns 35=8|150=8...
echo "35=D|11=101|55=AAPL|38=50|54=9" | nc localhost 8080
```

### HTTP REST API (Port `8080`)
- `GET /` — Interactive L2 trading terminal (`index.html`)
- `GET /api/books?symbol=AAPL` — Current JSON L2 order book snapshot
- `GET /api/config` — Active HTTP and WebSocket port configuration
- `POST /api/orders` — Submit order JSON (`{"symbol":"AAPL","orderId":1001,"price":15000,"quantity":100,"side":"BUY"}`)
- `POST /api/cancel` — Cancel order JSON (`{"symbol":"AAPL","orderId":1001}`)
- `POST /api/fix` — Submit pipe-delimited FIX 4.2 message in request body
- `POST /api/simulate` — Toggle synthetic traffic (`{"enabled":true,"symbol":"AAPL","rate":300000,"crossPct":30}`)

---

## Measured Benchmark Results

Observed via [`MatchstickBenchmark`](file:///c:/Users/navne/OneDrive/Desktop/Matchstick/src/test/java/com/matchstick/orderbook/benchmark/MatchstickBenchmark.java) using `HdrHistogram` (`1 ns – 60 s`, 3 sig-figs) on **Java 17.0.21.1 (Windows, 12 logical CPUs)** *(note: Windows `System.nanoTime()` timer granularity is ~100 ns)*:

| Component / Benchmark | Throughput | p50 | p99 | p99.9 | Heap Alloc |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `OrderBook.addOrder()` | 2,905,912 ops/s | 100 ns | 500 ns | 1.9 µs | — |
| `OrderBook.cancelOrder()` ($O(1)$) | 4,150,704 ops/s | 100 ns | 400 ns | 1.8 µs | — |
| `MatchingEngine.onNewOrder()` (Cross & Fill) | 2,778,430 ops/s | 100 ns | 400 ns | 600 ns | 0.00 B/match |
| `synchronized` Mutex (16 threads, 400k orders) | 1,693,281 ops/s | 900 ns | 209.3 µs | 1.27 ms | — |
| Disruptor Pipeline (Uncongested Hop) | 402,709 ops/s | **800 ns** | **2.2 µs** | **10.4 µs** | — |
| Disruptor Burst (8 threads, 400k orders) | **3,152,729 ops/s** | — | — | — | — |
| Pipeline + Async SPSC Binary WAL (50k events) | **866,907 events/s** | — | — | — | 35 B/event on disk |
| Atomic Snapshot (30,000 resting orders) | 31.93 ms | — | — | — | 720,050 B file |
| Cold Replay Recovery (50k events) | 1,086,288 events/s | — | — | — | 46.03 ms total |
| `FixMessageParser.parse()` (500k msgs) | **2,948,421 ops/s** | 200 ns | 900 ns | 3.6 µs | **0 bytes total** |

---

## Verified Failure-Mode Tests

Every phase includes dedicated tests demonstrating classic exchange failure modes and how Matchstick mitigates them:
- **Phase 1 (`Phase1FailureModesTest`):** Crossed-book invariant violation without matching; unsynchronized pointer corruption under 4 concurrent threads.
- **Phase 2 (`Phase2FailureModesTest`):** `synchronized` monitor lock tail-latency spike across 16 threads / 1,000,000 orders; lost execution volume under unguarded concurrent mutation.
- **Phase 3 (`Phase3FailureModesTest`):** Agrona MPSC queue overflow without backpressure across 32 threads; volatile data loss upon forcible child-JVM termination (`destroyForcibly()`).
- **Phase 4 (`Phase4FailureModesTest`):** `EOFException` on truncated direct snapshot writes vs. atomic temp-file rename protection; non-deterministic `System.nanoTime()` replay divergence caught by `ReplayProcessor`.
- **Phase 5 (`Phase5FailureModesTest`):** Malformed FIX fuzzing cleanly returning `35=8|150=8` without crashing the engine; slow-consumer TCP zero-window WebSocket frame shedding to prevent heap exhaustion.
