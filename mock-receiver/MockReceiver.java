import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * A webhook receiver for testing the engine, with no dependencies (JDK only).
 *
 * It behaves like a real customer endpoint that is sometimes broken:
 *   POST /hooks/...   receive a webhook. Misbehaviour is set per endpoint through
 *                     query parameters on the registered URL, falling back to env vars:
 *                       failRate  (FAIL_RATE)  chance of answering 500 without processing
 *                       slowRate  (SLOW_RATE)  chance of answering only after slowMs
 *                       slowMs    (SLOW_MS)    delay for slow answers; longer than the
 *                                              engine's timeout = the engine retries a
 *                                              webhook that was in fact processed
 *   It verifies signatures with its own HMAC code (not the engine's), rejects stale
 *   timestamps, and de-duplicates on webhook-id like a correct receiver should.
 *
 * Control API (used by the chaos and throughput tools):
 *   PUT  /_secrets?path=/hooks/x   body: signing secrets, one per line
 *   GET  /_stats[?prefix=/hooks/x] counts per path, plus a total for the prefix
 *   GET  /_ids?path=/hooks/x       unique webhook ids received, one per line
 *   POST /_reset                   forget everything
 *   GET  /_health                  liveness
 */
public final class MockReceiver {

    private static final long TOLERANCE_SECONDS = 300;

    /** What one endpoint path has seen. */
    static final class PathStats {
        final Set<String> ids = ConcurrentHashMap.newKeySet();
        final AtomicLong accepted = new AtomicLong();
        final AtomicLong duplicates = new AtomicLong();
        final AtomicLong failedOnPurpose = new AtomicLong();
        final AtomicLong rejectedSignature = new AtomicLong();
        final AtomicLong firstAtMillis = new AtomicLong(Long.MAX_VALUE);
        final AtomicLong lastAtMillis = new AtomicLong(0);

        void touch(long now) {
            firstAtMillis.accumulateAndGet(now, Math::min);
            lastAtMillis.accumulateAndGet(now, Math::max);
        }
    }

    private final Map<String, PathStats> stats = new ConcurrentHashMap<>();
    private final Map<String, List<byte[]>> secretsByPath = new ConcurrentHashMap<>();
    private final double defaultFailRate;
    private final double defaultSlowRate;
    private final long defaultSlowMillis;

    MockReceiver(double failRate, double slowRate, long slowMillis) {
        this.defaultFailRate = failRate;
        this.defaultSlowRate = slowRate;
        this.defaultSlowMillis = slowMillis;
    }

    public static void main(String[] args) throws IOException {
        int port = Integer.parseInt(env("PORT", "9090"));
        MockReceiver receiver = new MockReceiver(
                Double.parseDouble(env("FAIL_RATE", "0")),
                Double.parseDouble(env("SLOW_RATE", "0")),
                Long.parseLong(env("SLOW_MS", "0")));
        HttpServer server = HttpServer.create(new InetSocketAddress(port), 1024);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        server.createContext("/", receiver::handle);
        server.start();
        System.out.printf("mock receiver listening on :%d (failRate=%s slowRate=%s slowMs=%s)%n",
                port, receiver.defaultFailRate, receiver.defaultSlowRate, receiver.defaultSlowMillis);
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }

    void handle(HttpExchange exchange) throws IOException {
        try (exchange) {
            String path = exchange.getRequestURI().getPath();
            String method = exchange.getRequestMethod();
            Map<String, String> query = parseQuery(exchange.getRequestURI().getRawQuery());
            byte[] body;
            try (InputStream in = exchange.getRequestBody()) {
                body = in.readAllBytes();
            }
            if (path.equals("/_health")) {
                respond(exchange, 200, "ok");
            } else if (path.equals("/_stats") && method.equals("GET")) {
                respond(exchange, 200, statsJson(query.get("prefix")));
            } else if (path.equals("/_ids") && method.equals("GET")) {
                PathStats s = stats.get(query.getOrDefault("path", ""));
                respond(exchange, 200, s == null ? "" : String.join("\n", s.ids));
            } else if (path.equals("/_secrets") && method.equals("PUT")) {
                configureSecrets(query.get("path"), new String(body, StandardCharsets.UTF_8));
                respond(exchange, 204, "");
            } else if (path.equals("/_reset") && method.equals("POST")) {
                stats.clear();
                secretsByPath.clear();
                respond(exchange, 204, "");
            } else if (method.equals("POST") && !path.startsWith("/_")) {
                receiveWebhook(exchange, path, query, body);
            } else {
                respond(exchange, 404, "not found");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void receiveWebhook(HttpExchange exchange, String path, Map<String, String> query, byte[] body)
            throws IOException, InterruptedException {
        PathStats s = stats.computeIfAbsent(path, p -> new PathStats());
        String id = exchange.getRequestHeaders().getFirst("webhook-id");
        String timestamp = exchange.getRequestHeaders().getFirst("webhook-timestamp");
        String signature = exchange.getRequestHeaders().getFirst("webhook-signature");

        List<byte[]> secrets = secretsByPath.get(path);
        if (secrets != null) {
            String problem = verify(secrets, id, timestamp, signature, body);
            if (problem != null) {
                s.rejectedSignature.incrementAndGet();
                respond(exchange, 401, problem);
                return;
            }
        } else if (id == null || id.isBlank()) {
            respond(exchange, 400, "missing webhook-id");
            return;
        }

        ThreadLocalRandom random = ThreadLocalRandom.current();
        if (random.nextDouble() < rate(query, "failRate", defaultFailRate)) {
            s.failedOnPurpose.incrementAndGet();
            respond(exchange, 500, "simulated failure");
            return;
        }
        if (random.nextDouble() < rate(query, "slowRate", defaultSlowRate)) {
            Thread.sleep(number(query, "slowMs", defaultSlowMillis));
        }

        // Processed: record it. A correct receiver ignores ids it has already seen.
        long now = System.currentTimeMillis();
        s.accepted.incrementAndGet();
        if (!s.ids.add(id)) {
            s.duplicates.incrementAndGet();
        }
        s.touch(now);
        respond(exchange, 200, "ok");
    }

    /** Standard Webhooks check, written independently of the engine's code. Returns null if valid. */
    static String verify(List<byte[]> secrets, String id, String timestamp, String signature, byte[] body) {
        if (id == null || timestamp == null || signature == null) {
            return "missing webhook-id, webhook-timestamp or webhook-signature";
        }
        long ts;
        try {
            ts = Long.parseLong(timestamp.trim());
        } catch (NumberFormatException e) {
            return "bad timestamp";
        }
        if (Math.abs(Instant.now().getEpochSecond() - ts) > TOLERANCE_SECONDS) {
            return "timestamp outside tolerance";
        }
        byte[] prefix = (id + "." + ts + ".").getBytes(StandardCharsets.UTF_8);
        for (byte[] key : secrets) {
            byte[] expected;
            try {
                Mac mac = Mac.getInstance("HmacSHA256");
                mac.init(new SecretKeySpec(key, "HmacSHA256"));
                mac.update(prefix);
                expected = mac.doFinal(body);
            } catch (Exception e) {
                return "hmac failure: " + e;
            }
            for (String part : signature.trim().split(" ")) {
                if (part.startsWith("v1,")) {
                    try {
                        if (MessageDigest.isEqual(expected, Base64.getDecoder().decode(part.substring(3)))) {
                            return null;
                        }
                    } catch (IllegalArgumentException ignored) {
                        // not base64: try the next signature
                    }
                }
            }
        }
        return "signature mismatch";
    }

    private void configureSecrets(String path, String text) {
        if (path == null) {
            return;
        }
        List<byte[]> keys = text.lines().map(String::trim).filter(line -> !line.isEmpty())
                .map(line -> Base64.getDecoder().decode(line.startsWith("whsec_") ? line.substring(6) : line))
                .toList();
        secretsByPath.put(path, keys);
    }

    private String statsJson(String prefix) {
        Map<String, PathStats> sorted = new TreeMap<>(stats);
        StringBuilder json = new StringBuilder("{\"paths\":{");
        long accepted = 0;
        long unique = 0;
        long duplicates = 0;
        long failed = 0;
        long rejected = 0;
        long first = Long.MAX_VALUE;
        long last = 0;
        boolean comma = false;
        for (Map.Entry<String, PathStats> entry : sorted.entrySet()) {
            if (prefix != null && !entry.getKey().startsWith(prefix)) {
                continue;
            }
            PathStats s = entry.getValue();
            if (comma) {
                json.append(',');
            }
            comma = true;
            json.append('"').append(entry.getKey().replace("\"", "")).append("\":").append(statsObject(
                    s.accepted.get(), s.ids.size(), s.duplicates.get(), s.failedOnPurpose.get(),
                    s.rejectedSignature.get(), s.firstAtMillis.get(), s.lastAtMillis.get()));
            accepted += s.accepted.get();
            unique += s.ids.size();
            duplicates += s.duplicates.get();
            failed += s.failedOnPurpose.get();
            rejected += s.rejectedSignature.get();
            first = Math.min(first, s.firstAtMillis.get());
            last = Math.max(last, s.lastAtMillis.get());
        }
        json.append("},\"total\":").append(statsObject(accepted, unique, duplicates, failed, rejected, first, last));
        return json.append('}').toString();
    }

    private static String statsObject(long accepted, long unique, long duplicates, long failed, long rejected,
                                      long first, long last) {
        return "{\"accepted\":" + accepted + ",\"unique\":" + unique + ",\"duplicates\":" + duplicates
                + ",\"failedOnPurpose\":" + failed + ",\"rejectedSignature\":" + rejected
                + ",\"firstAtMillis\":" + (first == Long.MAX_VALUE ? 0 : first) + ",\"lastAtMillis\":" + last + "}";
    }

    private static double rate(Map<String, String> query, String name, double fallback) {
        String value = query.get(name);
        return value == null ? fallback : Double.parseDouble(value);
    }

    private static long number(Map<String, String> query, String name, long fallback) {
        String value = query.get(name);
        return value == null ? fallback : Long.parseLong(value);
    }

    private static Map<String, String> parseQuery(String rawQuery) {
        Map<String, String> values = new HashMap<>();
        if (rawQuery == null || rawQuery.isEmpty()) {
            return values;
        }
        for (String pair : rawQuery.split("&")) {
            int eq = pair.indexOf('=');
            String key = URLDecoder.decode(eq < 0 ? pair : pair.substring(0, eq), StandardCharsets.UTF_8);
            String value = eq < 0 ? "" : URLDecoder.decode(pair.substring(eq + 1), StandardCharsets.UTF_8);
            values.put(key, value);
        }
        return values;
    }

    private static void respond(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", body.startsWith("{") ? "application/json" : "text/plain");
        exchange.sendResponseHeaders(status, bytes.length == 0 ? -1 : bytes.length);
        if (bytes.length > 0) {
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(bytes);
            }
        }
    }
}
