package com.matchstick.orderbook.gateway;

import com.matchstick.orderbook.model.Side;
import com.matchstick.orderbook.server.MatchstickDemoServer;
import com.sun.management.ThreadMXBean;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.lang.management.ManagementFactory;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.WebSocket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

class FixGatewayAndParserTest {

    @Test
    @DisplayName("FixMessageParser parses FIX tags in single pass with zero heap allocations")
    void testSinglePassZeroAllocParser() {
        FixMessageParser parser = new FixMessageParser();
        ParsedFixMessage msg = new ParsedFixMessage();
        String sample = "35=D|11=1001|55=AAPL|44=15000|38=100|54=1";

        // Warmup JIT
        for (int i = 0; i < 5_000; i++) {
            assertThat(parser.parse(sample, msg)).isTrue();
        }

        ThreadMXBean bean = (ThreadMXBean) ManagementFactory.getThreadMXBean();
        bean.setThreadAllocatedMemoryEnabled(true);
        long tid = Thread.currentThread().getId();

        long before = bean.getThreadAllocatedBytes(tid);
        boolean ok = parser.parse(sample, msg);
        long after = bean.getThreadAllocatedBytes(tid);

        assertThat(ok).isTrue();
        assertThat(msg.getMsgType()).isEqualTo('D');
        assertThat(msg.getClOrdId()).isEqualTo(1001L);
        assertThat(msg.symbolEquals("AAPL")).isTrue();
        assertThat(msg.getPrice()).isEqualTo(15000);
        assertThat(msg.getQuantity()).isEqualTo(100);
        assertThat(msg.getSide()).isEqualTo(Side.BUY);
        assertThat(after - before).as("Single-pass FIX parsing must allocate 0 bytes").isZero();
    }

    @Test
    @DisplayName("End-to-End FIX & Market Data Flow: 35=D -> 35=8|150=0, BOOK_DEPTH WS, crossing -> 150=2 & TRADE WS")
    void testEndToEndFixAndWebSocketMarketData() throws Exception {
        List<String> asyncExecutionReports = new CopyOnWriteArrayList<>();
        List<String> wsMessages = new CopyOnWriteArrayList<>();

        try (MatchstickDemoServer server = new MatchstickDemoServer(0, 0, List.of("AAPL", "BTC"), asyncExecutionReports::add)) {
            server.start();
            int httpPort = server.getHttpPort();
            int wsPort = server.getWsPort();

            HttpClient httpClient = HttpClient.newHttpClient();
            WebSocket ws = httpClient.newWebSocketBuilder()
                    .buildAsync(URI.create("ws://127.0.0.1:" + wsPort), new WebSocket.Listener() {
                        private final StringBuilder partial = new StringBuilder();

                        @Override
                        public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
                            partial.append(data);
                            if (last) {
                                wsMessages.add(partial.toString());
                                partial.setLength(0);
                            }
                            webSocket.request(1);
                            return null;
                        }
                    }).get(5, TimeUnit.SECONDS);

            // Wait briefly for WebSocket handshake registration
            long hsDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (server.getWebSocketServer().getConnectedClientCount() < 1 && System.nanoTime() < hsDeadline) {
                Thread.sleep(10);
            }
            assertThat(server.getWebSocketServer().getConnectedClientCount()).isEqualTo(1);

            // 1. Transmit raw FIX New Order Single over TCP socket
            String ackReport = sendTcpFixLine(httpPort, "35=D|11=1001|55=AAPL|44=15000|38=100|54=1");
            assertThat(ackReport).startsWith("35=8|150=0|").contains("11=1001").contains("55=AAPL");

            // 2. Verify WebSocket receives updated L2 BOOK_DEPTH for AAPL
            awaitCondition(() -> wsMessages.stream().anyMatch(m ->
                    m.contains("\"type\":\"BOOK_DEPTH\"")
                            && m.contains("\"symbol\":\"AAPL\"")
                            && m.contains("\"bestBid\":15000")), 5_000);

            // 3. Submit crossing SELL FIX order
            String sellAck = sendTcpFixLine(httpPort, "35=D|11=1002|55=AAPL|44=15000|38=100|54=2");
            assertThat(sellAck).startsWith("35=8|150=0|").contains("11=1002");

            // 4. Verify Execution Report 150=2 (Fill) and TRADE WebSocket event are emitted
            awaitCondition(() -> asyncExecutionReports.stream().anyMatch(r ->
                    r.contains("35=8|150=2|") && r.contains("31=15000") && r.contains("32=100")), 5_000);
            awaitCondition(() -> wsMessages.stream().anyMatch(m ->
                    m.contains("\"type\":\"TRADE\"")
                            && m.contains("\"symbol\":\"AAPL\"")
                            && m.contains("\"price\":15000")
                            && m.contains("\"quantity\":100")), 5_000);

            // 5. Verify METRICS WebSocket event includes live HdrHistogram latency percentiles
            awaitCondition(() -> wsMessages.stream().anyMatch(m ->
                    m.contains("\"type\":\"METRICS\"")
                            && m.contains("\"p50LatencyNs\":")
                            && !m.contains("\"p50LatencyNs\":0")), 5_000);

            // 6. Verify HTTP dashboard & REST API
            HttpResponse<String> htmlResp = httpClient.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + httpPort + "/")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(htmlResp.statusCode()).isEqualTo(200);
            assertThat(htmlResp.body()).contains("Matchstick Exchange Terminal");

            ws.sendClose(WebSocket.NORMAL_CLOSURE, "done").get(2, TimeUnit.SECONDS);
        }
    }

    private static String sendTcpFixLine(int port, String fixLine) throws Exception {
        try (Socket socket = new Socket("127.0.0.1", port)) {
            OutputStream out = socket.getOutputStream();
            out.write((fixLine + "\n").getBytes(StandardCharsets.UTF_8));
            out.flush();
            BufferedReader reader = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
            return reader.readLine();
        }
    }

    private static void awaitCondition(java.util.function.BooleanSupplier condition, long timeoutMs)
            throws InterruptedException {
        long deadline = System.nanoTime() + timeoutMs * 1_000_000L;
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() >= deadline) {
                throw new AssertionError("Timed out waiting for expected async condition");
            }
            Thread.sleep(10);
        }
    }
}
