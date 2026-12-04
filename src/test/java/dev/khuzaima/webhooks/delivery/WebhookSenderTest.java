package dev.khuzaima.webhooks.delivery;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import dev.khuzaima.webhooks.security.UrlPolicy;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class WebhookSenderTest {

    private static final byte[] BODY = "{\"id\":\"evt_1\"}".getBytes(StandardCharsets.UTF_8);
    private static final Clock CLOCK = Clock.fixed(Instant.parse("2026-12-03T20:00:00Z"), ZoneOffset.UTC);

    @FunctionalInterface
    interface Handler {
        void handle(HttpExchange exchange) throws Exception;
    }

    private HttpServer server;
    private final CopyOnWriteArrayList<HttpExchange> seen = new CopyOnWriteArrayList<>();
    private final CopyOnWriteArrayList<String> seenBodies = new CopyOnWriteArrayList<>();

    @AfterEach
    void stopServer() {
        if (server != null) {
            server.stop(0);
        }
    }

    private String serve(Handler handler) throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        server.createContext("/", exchange -> {
            try (exchange) {
                seen.add(exchange);
                seenBodies.add(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
                handler.handle(exchange);
            } catch (Exception e) {
                throw new IOException(e);
            }
        });
        server.start();
        return "http://127.0.0.1:" + server.getAddress().getPort() + "/hook";
    }

    private static void respond(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(status, bytes.length == 0 ? -1 : bytes.length);
        if (bytes.length > 0) {
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(bytes);
            }
        }
    }

    private static WebhookSender sender(Duration requestTimeout, boolean allowPrivateNetworks) {
        Duration connectTimeout = Duration.ofMillis(500);
        return new WebhookSender(WebhookSender.newHttpClient(connectTimeout), new UrlPolicy(allowPrivateNetworks),
                connectTimeout, requestTimeout, 64, CLOCK);
    }

    @Test
    void a2xxIsDeliveredAndAllHeadersArrive() throws Exception {
        String url = serve(exchange -> respond(exchange, 204, ""));

        SendResult result = sender(Duration.ofSeconds(2), true).send(url, Map.of("webhook-id", "evt_1"), BODY);

        assertTrue(result.success(), String.valueOf(result));
        assertEquals(204, result.httpStatus());
        assertNull(result.error());
        HttpExchange exchange = seen.get(0);
        assertEquals("POST", exchange.getRequestMethod());
        assertEquals("evt_1", exchange.getRequestHeaders().getFirst("webhook-id"));
        assertEquals("application/json", exchange.getRequestHeaders().getFirst("Content-Type"));
        assertEquals(WebhookSender.USER_AGENT, exchange.getRequestHeaders().getFirst("User-Agent"));
        assertEquals("{\"id\":\"evt_1\"}", seenBodies.get(0));
    }

    @Test
    void non2xxIsAFailureWithTheStartOfTheResponseBody() throws Exception {
        String url = serve(exchange -> respond(exchange, 500, "database\nis down"));

        SendResult result = sender(Duration.ofSeconds(2), true).send(url, Map.of(), BODY);

        assertFalse(result.success());
        assertEquals(500, result.httpStatus());
        assertEquals("HTTP 500: database is down", result.error());
        assertNull(result.retryAfter(), "Retry-After is only read on 429 and 503");
    }

    @Test
    void redirectsAreNotFollowed() throws Exception {
        String url = serve(exchange -> {
            exchange.getResponseHeaders().add("Location", "http://169.254.169.254/latest/meta-data");
            respond(exchange, 302, "");
        });

        SendResult result = sender(Duration.ofSeconds(2), true).send(url, Map.of(), BODY);

        assertFalse(result.success());
        assertEquals(302, result.httpStatus());
        assertEquals(1, seen.size());
    }

    @Test
    void onlyTheFirstBytesOfAHugeErrorBodyAreKept() throws Exception {
        String url = serve(exchange -> respond(exchange, 500, "x".repeat(1_000_000)));

        SendResult result = sender(Duration.ofSeconds(5), true).send(url, Map.of(), BODY);

        assertEquals("HTTP 500: " + "x".repeat(64), result.error());
    }

    @Test
    void aSlowReceiverTimesOut() throws Exception {
        String url = serve(exchange -> {
            Thread.sleep(3000);
            respond(exchange, 200, "");
        });

        SendResult result = sender(Duration.ofMillis(300), true).send(url, Map.of(), BODY);

        assertFalse(result.success());
        assertNull(result.httpStatus());
        assertTrue(result.error().contains("timed out"), result.error());
        assertTrue(result.latencyMs() < 2000, "took " + result.latencyMs() + " ms");
    }

    @Test
    void aReceiverThatDripsItsBodyHitsTheTotalDeadline() throws Exception {
        String url = serve(exchange -> {
            exchange.sendResponseHeaders(500, 0);
            try (OutputStream out = exchange.getResponseBody()) {
                for (int i = 0; i < 30; i++) {
                    out.write('x');
                    out.flush();
                    Thread.sleep(100);
                }
            }
        });

        SendResult result = sender(Duration.ofMillis(500), true).send(url, Map.of(), BODY);

        assertFalse(result.success());
        assertTrue(result.error().contains("timed out"), result.error());
        assertTrue(result.latencyMs() < 2500, "took " + result.latencyMs() + " ms");
    }

    @Test
    void aRefusedConnectionIsAFailure() throws Exception {
        int closedPort;
        try (ServerSocket socket = new ServerSocket(0)) {
            closedPort = socket.getLocalPort();
        }

        SendResult result = sender(Duration.ofSeconds(1), true).send("http://127.0.0.1:" + closedPort + "/hook", Map.of(), BODY);

        assertFalse(result.success());
        assertNull(result.httpStatus());
        assertTrue(result.error().startsWith("connection failed"), result.error());
    }

    @Test
    void retryAfterIsReadOn429And503() throws Exception {
        String url = serve(exchange -> {
            exchange.getResponseHeaders().add("Retry-After", "7");
            respond(exchange, 429, "slow down");
        });

        SendResult result = sender(Duration.ofSeconds(2), true).send(url, Map.of(), BODY);

        assertEquals(429, result.httpStatus());
        assertEquals(Duration.ofSeconds(7), result.retryAfter());
    }

    @Test
    void parsesBothRetryAfterFormats() {
        Instant now = CLOCK.instant();
        String inTwoMinutes = DateTimeFormatter.RFC_1123_DATE_TIME.format(now.plusSeconds(120).atZone(ZoneOffset.UTC));

        assertEquals(Duration.ofSeconds(30), WebhookSender.parseRetryAfter("30", now));
        assertEquals(Duration.ofSeconds(120), WebhookSender.parseRetryAfter(inTwoMinutes, now));
        assertEquals(Duration.ZERO, WebhookSender.parseRetryAfter("Wed, 21 Oct 2015 07:28:00 GMT", now));
        assertNull(WebhookSender.parseRetryAfter("soon", now));
        assertNull(WebhookSender.parseRetryAfter("-5", now));
        assertNull(WebhookSender.parseRetryAfter(null, now));
    }

    @Test
    void privateDestinationsAreBlockedAtSendTimeUnlessAllowed() throws Exception {
        String url = serve(exchange -> respond(exchange, 200, ""));

        SendResult result = sender(Duration.ofSeconds(1), false).send(url, Map.of(), BODY);

        assertFalse(result.success());
        assertTrue(result.error().startsWith("blocked:"), result.error());
        assertEquals(0, seen.size(), "the request must never leave the worker");
    }
}
