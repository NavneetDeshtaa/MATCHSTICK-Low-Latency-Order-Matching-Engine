package com.matchstick.orderbook.server;

import com.matchstick.orderbook.engine.OrderBook;
import com.matchstick.orderbook.engine.OrderLifecycleListener;
import com.matchstick.orderbook.engine.PriceLevel;
import com.matchstick.orderbook.engine.TradeListener;
import com.matchstick.orderbook.gateway.FixExecutionReportListener;
import com.matchstick.orderbook.gateway.FixGateway;
import com.matchstick.orderbook.gateway.MarketDataPublisher;
import com.matchstick.orderbook.gateway.MarketDataWebSocketServer;
import com.matchstick.orderbook.model.Order;
import com.matchstick.orderbook.model.Side;
import com.matchstick.orderbook.pipeline.DisruptorEventProcessor;
import com.matchstick.orderbook.pipeline.EnginePartition;
import com.matchstick.orderbook.pipeline.IngressPublisher;
import com.matchstick.orderbook.pipeline.OrderRouter;
import org.HdrHistogram.Histogram;
import org.HdrHistogram.SingleWriterRecorder;

import java.io.BufferedInputStream;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Embedded exchange server exposing:
 * <ul>
 *     <li>Port 8080 (configurable): Multi-protocol TCP listener serving the Matchstick Web Dashboard UI + REST API
 *     and raw pipe-delimited FIX 4.2 TCP clients (e.g., {@code nc localhost 8080}).</li>
 *     <li>Port 8081 (configurable): Non-blocking WebSocket market data server streaming {@code TRADE},
 *     {@code BOOK_DEPTH}, and {@code METRICS}.</li>
 * </ul>
 */
public class MatchstickDemoServer implements AutoCloseable {

    public static final int DEFAULT_HTTP_FIX_PORT = 8080;
    public static final int DEFAULT_WS_PORT = 8081;

    private static final Pattern JSON_STRING_FIELD = Pattern.compile("\"(\\w+)\"\\s*:\\s*\"([^\"]*)\"");
    private static final Pattern JSON_NUMBER_FIELD = Pattern.compile("\"(\\w+)\"\\s*:\\s*(-?\\d+)");
    private static final Pattern JSON_BOOL_FIELD = Pattern.compile("\"(\\w+)\"\\s*:\\s*(true|false)");

    private final int requestedHttpPort;
    private final OrderRouter orderRouter;
    private final MarketDataWebSocketServer webSocketServer;
    private final MarketDataPublisher marketDataPublisher;
    private final FixGateway fixGateway;

    private final AtomicLong totalTrades = new AtomicLong(0);
    private final AtomicLong simulatorOrderId = new AtomicLong(100_000L);
    private final AtomicBoolean simulatorRunning = new AtomicBoolean(false);
    private final long[] simRollingIds = new long[8192];
    private int simRollingCursor = 0;
    private volatile String simulatorSymbol = "AAPL";
    private volatile int simulatorRatePerSec = 200;
    private volatile int simulatorCrossPct = 30;

    private final byte[] dashboardHtmlBytes;
    private final Histogram intervalLatencyHistogram = new Histogram(1L, 60_000_000_000L, 2);
    private final Histogram aggregateLatencyHistogram = new Histogram(1L, 60_000_000_000L, 2);
    private ServerSocket tcpServerSocket;
    private ExecutorService connectionExecutor;
    private Thread acceptThread;
    private ScheduledExecutorService scheduler;
    private volatile boolean running;
    private volatile int boundHttpPort = -1;

    public MatchstickDemoServer() {
        this(DEFAULT_HTTP_FIX_PORT, DEFAULT_WS_PORT, List.of("AAPL", "BTC"), null);
    }

    public MatchstickDemoServer(int httpFixPort, int wsPort, List<String> symbols, FixExecutionReportListener fixListener) {
        this.requestedHttpPort = httpFixPort;
        this.orderRouter = new OrderRouter();
        this.webSocketServer = new MarketDataWebSocketServer(wsPort);
        this.marketDataPublisher = new MarketDataPublisher(this.webSocketServer);
        this.fixGateway = new FixGateway(this.orderRouter, fixListener);
        this.dashboardHtmlBytes = loadDashboardHtml();

        for (String symbol : symbols) {
            TradeListener fixTrade = fixGateway.createTradeListener(symbol);
            OrderLifecycleListener fixLifecycle = fixGateway.createLifecycleListener(symbol);
            TradeListener combinedTrade = trade -> {
                totalTrades.incrementAndGet();
                fixTrade.onTrade(trade);
            };
            EnginePartition partition = new EnginePartition(
                    symbol,
                    combinedTrade,
                    fixLifecycle,
                    IngressPublisher.DEFAULT_QUEUE_CAPACITY,
                    DisruptorEventProcessor.DEFAULT_RING_BUFFER_SIZE,
                    null,
                    0L,
                    this.marketDataPublisher,
                    true
            );
            this.orderRouter.registerPartition(partition);
        }
    }

    public synchronized void start() {
        if (running) {
            return;
        }
        webSocketServer.start();
        marketDataPublisher.start();
        orderRouter.startAll();

        try {
            tcpServerSocket = new ServerSocket();
            tcpServerSocket.setReuseAddress(true);
            tcpServerSocket.bind(new InetSocketAddress(requestedHttpPort));
            boundHttpPort = tcpServerSocket.getLocalPort();
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to bind MatchstickDemoServer on port " + requestedHttpPort, e);
        }

        running = true;
        connectionExecutor = Executors.newCachedThreadPool(r -> {
            Thread t = new Thread(r, "matchstick-client-worker");
            t.setDaemon(true);
            return t;
        });

        acceptThread = new Thread(this::acceptLoop, "matchstick-http-fix-acceptor");
        acceptThread.setDaemon(true);
        acceptThread.start();

        scheduler = Executors.newScheduledThreadPool(2, r -> {
            Thread t = new Thread(r, "matchstick-scheduler");
            t.setDaemon(true);
            return t;
        });
        scheduler.scheduleAtFixedRate(this::publishMetricsTick, 500, 500, TimeUnit.MILLISECONDS);
        scheduler.scheduleAtFixedRate(this::simulatorTick, 50, 50, TimeUnit.MILLISECONDS);
    }

    private void acceptLoop() {
        while (running) {
            try {
                Socket client = tcpServerSocket.accept();
                connectionExecutor.submit(() -> handleConnection(client));
            } catch (IOException e) {
                if (running) {
                    // Transient accept error
                }
            }
        }
    }

    private void handleConnection(Socket socket) {
        try (socket) {
            socket.setSoTimeout(5000);
            BufferedInputStream bis = new BufferedInputStream(socket.getInputStream());
            OutputStream out = socket.getOutputStream();

            bis.mark(16);
            byte[] prefixBytes = new byte[8];
            int peeked = bis.read(prefixBytes);
            if (peeked <= 0) {
                return;
            }
            bis.reset();

            String prefix = new String(prefixBytes, 0, peeked, StandardCharsets.US_ASCII);
            if (isHttpPrefix(prefix)) {
                handleHttpRequest(bis, out);
            } else {
                handleRawFixStream(bis, out);
            }
        } catch (IOException ignored) {
        }
    }

    private static boolean isHttpPrefix(String prefix) {
        return prefix.startsWith("GET ")
                || prefix.startsWith("POST ")
                || prefix.startsWith("PUT ")
                || prefix.startsWith("DELETE ")
                || prefix.startsWith("OPTIONS ")
                || prefix.startsWith("HEAD ");
    }

    private void handleRawFixStream(InputStream in, OutputStream out) throws IOException {
        BufferedReader reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8));
        String line;
        while ((line = reader.readLine()) != null) {
            String trimmed = line.trim();
            if (trimmed.isEmpty()) {
                continue;
            }
            String report = fixGateway.submitFixMessage(trimmed);
            out.write((report + "\n").getBytes(StandardCharsets.UTF_8));
            out.flush();
        }
    }

    private void handleHttpRequest(InputStream in, OutputStream out) throws IOException {
        BufferedReader reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8));
        String requestLine = reader.readLine();
        if (requestLine == null || requestLine.isBlank()) {
            return;
        }

        String[] parts = requestLine.split(" ");
        String method = parts.length > 0 ? parts[0] : "GET";
        String fullPath = parts.length > 1 ? parts[1] : "/";
        String path = fullPath;
        String query = "";
        int qIdx = fullPath.indexOf('?');
        if (qIdx >= 0) {
            path = fullPath.substring(0, qIdx);
            query = fullPath.substring(qIdx + 1);
        }

        int contentLength = 0;
        String headerLine;
        while ((headerLine = reader.readLine()) != null && !headerLine.isEmpty()) {
            int colon = headerLine.indexOf(':');
            if (colon > 0) {
                String key = headerLine.substring(0, colon).trim();
                if ("Content-Length".equalsIgnoreCase(key)) {
                    contentLength = Integer.parseInt(headerLine.substring(colon + 1).trim());
                }
            }
        }

        String body = "";
        if (contentLength > 0) {
            char[] buf = new char[contentLength];
            int totalRead = 0;
            while (totalRead < contentLength) {
                int r = reader.read(buf, totalRead, contentLength - totalRead);
                if (r == -1) {
                    break;
                }
                totalRead += r;
            }
            body = new String(buf, 0, totalRead);
        }

        routeHttp(method, path, query, body, out);
    }

    private void routeHttp(String method, String path, String query, String body, OutputStream out) throws IOException {
        if ("GET".equals(method) && "/".equals(path)) {
            writeHttpResponse(out, 200, "text/html; charset=utf-8", dashboardHtmlBytes);
            return;
        }
        if ("GET".equals(method) && "/api/config".equals(path)) {
            String json = "{\"httpPort\":" + boundHttpPort + ",\"wsPort\":" + webSocketServer.getPort() + "}";
            writeHttpResponse(out, 200, "application/json", json.getBytes(StandardCharsets.UTF_8));
            return;
        }
        if ("GET".equals(method) && "/api/books".equals(path)) {
            String symbol = extractQueryParam(query, "symbol", "AAPL");
            EnginePartition partition = orderRouter.getPartition(symbol);
            if (partition == null) {
                writeHttpResponse(out, 404, "application/json", "{\"error\":\"Unknown symbol\"}".getBytes(StandardCharsets.UTF_8));
                return;
            }
            String json = buildBookSnapshotJson(partition.getOrderBook());
            writeHttpResponse(out, 200, "application/json", json.getBytes(StandardCharsets.UTF_8));
            return;
        }
        if ("POST".equals(method) && "/api/fix".equals(path)) {
            String report = fixGateway.submitFixMessage(body.trim());
            writeHttpResponse(out, 200, "text/plain; charset=utf-8", report.getBytes(StandardCharsets.UTF_8));
            return;
        }
        if ("POST".equals(method) && "/api/orders".equals(path)) {
            String symbol = extractJsonString(body, "symbol", "AAPL");
            long orderId = extractJsonLong(body, "orderId", simulatorOrderId.incrementAndGet());
            int price = (int) extractJsonLong(body, "price", 15000);
            int quantity = (int) extractJsonLong(body, "quantity", 10);
            String sideStr = extractJsonString(body, "side", "BUY").toUpperCase(Locale.ROOT);
            Side side = "SELL".equals(sideStr) ? Side.SELL : Side.BUY;

            orderRouter.routeNewOrder(new Order(orderId, price, quantity, System.nanoTime(), side, symbol));
            String resp = "{\"status\":\"SUBMITTED\",\"orderId\":" + orderId + ",\"symbol\":\"" + symbol + "\"}";
            writeHttpResponse(out, 200, "application/json", resp.getBytes(StandardCharsets.UTF_8));
            return;
        }
        if ("POST".equals(method) && "/api/cancel".equals(path)) {
            String symbol = extractJsonString(body, "symbol", "AAPL");
            long orderId = extractJsonLong(body, "orderId", -1L);
            if (orderId <= 0) {
                writeHttpResponse(out, 400, "application/json", "{\"error\":\"Invalid orderId\"}".getBytes(StandardCharsets.UTF_8));
                return;
            }
            orderRouter.routeCancel(symbol, orderId);
            String resp = "{\"status\":\"CANCEL_SUBMITTED\",\"orderId\":" + orderId + "}";
            writeHttpResponse(out, 200, "application/json", resp.getBytes(StandardCharsets.UTF_8));
            return;
        }
        if ("POST".equals(method) && "/api/simulate".equals(path)) {
            boolean enabled = extractJsonBool(body, "enabled", false);
            this.simulatorSymbol = extractJsonString(body, "symbol", "AAPL");
            this.simulatorRatePerSec = (int) Math.max(20, Math.min(500_000, extractJsonLong(body, "rate", 200)));
            this.simulatorCrossPct = (int) Math.max(0, Math.min(100, extractJsonLong(body, "crossPct", 30)));
            this.simulatorRunning.set(enabled);
            String resp = "{\"simulatorRunning\":" + enabled
                    + ",\"symbol\":\"" + simulatorSymbol
                    + "\",\"rate\":" + simulatorRatePerSec + "}";
            writeHttpResponse(out, 200, "application/json", resp.getBytes(StandardCharsets.UTF_8));
            return;
        }
        writeHttpResponse(out, 404, "text/plain", "Not Found".getBytes(StandardCharsets.UTF_8));
    }

    private void publishMetricsTick() {
        if (!running) {
            return;
        }
        long totalOrders = 0;
        aggregateLatencyHistogram.reset();
        for (EnginePartition p : orderRouter.getPartitions()) {
            totalOrders += p.getProcessedEventCount();
            SingleWriterRecorder recorder = p.getLatencyRecorder();
            if (recorder != null) {
                intervalLatencyHistogram.reset();
                recorder.getIntervalHistogramInto(intervalLatencyHistogram);
                aggregateLatencyHistogram.add(intervalLatencyHistogram);
            }
        }
        long p50 = aggregateLatencyHistogram.getTotalCount() > 0
                ? aggregateLatencyHistogram.getValueAtPercentile(50.0) : 0L;
        long p99 = aggregateLatencyHistogram.getTotalCount() > 0
                ? aggregateLatencyHistogram.getValueAtPercentile(99.0) : 0L;
        long p999 = aggregateLatencyHistogram.getTotalCount() > 0
                ? aggregateLatencyHistogram.getValueAtPercentile(99.9) : 0L;
        marketDataPublisher.offerMetrics(totalOrders, totalTrades.get(), p50, p99, p999);
    }

    private void simulatorTick() {
        if (!running || !simulatorRunning.get()) {
            return;
        }
        String symbol = simulatorSymbol;
        if (orderRouter.getPartition(symbol) == null) {
            return;
        }
        int ordersThisTick = Math.max(1, simulatorRatePerSec / 20); // 20 ticks/sec
        ThreadLocalRandom rnd = ThreadLocalRandom.current();
        int basePrice = "BTC".equals(symbol) ? 6500000 : 15000;

        for (int i = 0; i < ordersThisTick; i++) {
            long id = simulatorOrderId.incrementAndGet();
            Side side = rnd.nextBoolean() ? Side.BUY : Side.SELL;
            boolean cross = rnd.nextInt(100) < simulatorCrossPct;
            int offset = cross
                    ? (side == Side.BUY ? rnd.nextInt(1, 5) : -rnd.nextInt(1, 5))
                    : (side == Side.BUY ? -rnd.nextInt(1, 12) : rnd.nextInt(1, 12));
            int price = Math.max(100, basePrice + offset * 10);
            int qty = rnd.nextInt(1, 50);

            // Bound resting order count under high-rate simulation by cancelling aged resting orders
            if (!cross) {
                long oldId = simRollingIds[simRollingCursor];
                if (oldId > 0) {
                    orderRouter.routeCancel(symbol, oldId);
                }
                simRollingIds[simRollingCursor] = id;
                simRollingCursor = (simRollingCursor + 1) & (simRollingIds.length - 1);
            }

            orderRouter.routeNewOrder(new Order(id, price, qty, System.nanoTime(), side, symbol));
        }
    }

    private static void writeHttpResponse(OutputStream out, int status, String contentType, byte[] body)
            throws IOException {
        String statusText = switch (status) {
            case 200 -> "OK";
            case 400 -> "Bad Request";
            case 404 -> "Not Found";
            default -> "Error";
        };
        String headers = "HTTP/1.1 " + status + " " + statusText + "\r\n"
                + "Content-Type: " + contentType + "\r\n"
                + "Content-Length: " + body.length + "\r\n"
                + "Access-Control-Allow-Origin: *\r\n"
                + "Connection: close\r\n\r\n";
        out.write(headers.getBytes(StandardCharsets.US_ASCII));
        out.write(body);
        out.flush();
    }

    private static String buildBookSnapshotJson(OrderBook book) {
        int bestBid = book.bestBid();
        int bestAsk = book.bestAsk();
        int spread = (bestBid > 0 && bestAsk > 0) ? (bestAsk - bestBid) : -1;

        StringBuilder sb = new StringBuilder(512);
        sb.append("{\"type\":\"BOOK_DEPTH\",\"symbol\":\"").append(book.getInstrumentId())
                .append("\",\"bestBid\":").append(bestBid)
                .append(",\"bestAsk\":").append(bestAsk)
                .append(",\"spread\":").append(spread)
                .append(",\"bidDepth\":").append(book.getBidDepth())
                .append(",\"askDepth\":").append(book.getAskDepth())
                .append(",\"bids\":");
        appendLevelsJson(sb, book.getBidLevels(10));
        sb.append(",\"asks\":");
        appendLevelsJson(sb, book.getAskLevels(10));
        sb.append('}');
        return sb.toString();
    }

    private static void appendLevelsJson(StringBuilder sb, List<PriceLevel> levels) {
        sb.append('[');
        for (int i = 0; i < levels.size(); i++) {
            PriceLevel lvl = levels.get(i);
            if (i > 0) {
                sb.append(',');
            }
            sb.append('[').append(lvl.getPrice()).append(',')
                    .append(lvl.getTotalQuantity()).append(',')
                    .append(lvl.getOrderCount()).append(']');
        }
        sb.append(']');
    }

    private static byte[] loadDashboardHtml() {
        try (InputStream is = MatchstickDemoServer.class.getResourceAsStream("/web/index.html")) {
            if (is == null) {
                return "<html><body><h1>Matchstick Terminal</h1></body></html>".getBytes(StandardCharsets.UTF_8);
            }
            return is.readAllBytes();
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to load /web/index.html", e);
        }
    }

    private static String extractQueryParam(String query, String key, String defaultVal) {
        for (String pair : query.split("&")) {
            int eq = pair.indexOf('=');
            if (eq > 0 && key.equals(pair.substring(0, eq))) {
                return pair.substring(eq + 1);
            }
        }
        return defaultVal;
    }

    private static String extractJsonString(String json, String field, String defaultVal) {
        Matcher m = JSON_STRING_FIELD.matcher(json);
        while (m.find()) {
            if (Objects.equals(field, m.group(1))) {
                return m.group(2);
            }
        }
        return defaultVal;
    }

    private static long extractJsonLong(String json, String field, long defaultVal) {
        Matcher m = JSON_NUMBER_FIELD.matcher(json);
        while (m.find()) {
            if (Objects.equals(field, m.group(1))) {
                return Long.parseLong(m.group(2));
            }
        }
        return defaultVal;
    }

    private static boolean extractJsonBool(String json, String field, boolean defaultVal) {
        Matcher m = JSON_BOOL_FIELD.matcher(json);
        while (m.find()) {
            if (Objects.equals(field, m.group(1))) {
                return Boolean.parseBoolean(m.group(2));
            }
        }
        return defaultVal;
    }

    @Override
    public synchronized void close() {
        if (!running) {
            return;
        }
        running = false;
        simulatorRunning.set(false);
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
        if (tcpServerSocket != null) {
            try {
                tcpServerSocket.close();
            } catch (IOException ignored) {
            }
        }
        if (connectionExecutor != null) {
            connectionExecutor.shutdownNow();
        }
        orderRouter.shutdownAll();
        marketDataPublisher.close();
        webSocketServer.close();
    }

    public int getHttpPort() {
        return boundHttpPort;
    }

    public int getWsPort() {
        return webSocketServer.getPort();
    }

    public OrderRouter getOrderRouter() {
        return orderRouter;
    }

    public FixGateway getFixGateway() {
        return fixGateway;
    }

    public MarketDataPublisher getMarketDataPublisher() {
        return marketDataPublisher;
    }

    public MarketDataWebSocketServer getWebSocketServer() {
        return webSocketServer;
    }

    public static void main(String[] args) throws InterruptedException {
        MatchstickDemoServer server = new MatchstickDemoServer();
        server.start();
        System.out.printf("Matchstick Demo Server running -> Dashboard/FIX TCP: http://localhost:%d | WS: ws://localhost:%d%n",
                server.getHttpPort(), server.getWsPort());
        Thread.currentThread().join();
    }
}
