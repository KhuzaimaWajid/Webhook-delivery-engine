import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Chaos and throughput tests for the webhook delivery engine. Runs inside Docker
 * Compose next to the stack and controls worker containers through the Docker CLI
 * (the Docker socket is mounted into this container).
 *
 *   chaos       Publish EVENTS events while killing random worker containers
 *               (SIGKILL, no graceful shutdown), then wait for the queue to drain and
 *               compare every accepted event id with what the receiver got.
 *               Pass = 0 lost. Duplicates are allowed (at-least-once) but counted.
 *
 *   throughput  For 1, 2 and 4 workers: queue TP_DELIVERIES deliveries with the
 *               workers stopped, start N workers, and time the drain using the
 *               receiver's first/last arrival times (worker startup is excluded).
 *
 * Results go to stdout and to /results/*.md.
 */
public final class LoadTool {

    private static final DateTimeFormatter RUN_ID = DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss");

    private final String apiUrl = env("API_URL", "http://api:8080");
    private final String receiverUrl = env("RECEIVER_URL", "http://receiver:9090");
    /** How workers reach the receiver; it differs from RECEIVER_URL when this tool runs outside Docker. */
    private final String receiverUrlForWorkers = env("RECEIVER_URL_FOR_WORKERS", env("RECEIVER_URL", "http://receiver:9090"));
    private final String adminToken = env("ADMIN_TOKEN", "local-admin-token");
    private final Path resultsDir = Path.of(env("RESULTS_DIR", "/results"));
    private final String workerLabel = env("WORKER_LABEL", "webhooks.role=worker");
    private final HttpClient http = HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(5))
            .build();
    private final long startNanos = System.nanoTime();
    private String project;

    public static void main(String[] args) throws Exception {
        String mode = args.length > 0 ? args[0] : "chaos";
        LoadTool tool = new LoadTool();
        int exitCode = switch (mode) {
            case "chaos" -> tool.chaos();
            case "throughput" -> tool.throughput();
            default -> {
                System.err.println("usage: LoadTool chaos|throughput");
                yield 2;
            }
        };
        System.exit(exitCode);
    }

    // ------------------------------------------------------------------ chaos

    private int chaos() throws Exception {
        int events = intEnv("EVENTS", 100_000);
        int concurrency = intEnv("CONCURRENCY", 32);
        double killIntervalSeconds = doubleEnv("KILL_INTERVAL_SECONDS", 5);
        double restartDelaySeconds = doubleEnv("RESTART_DELAY_SECONDS", 3);
        double failRate = doubleEnv("FAIL_RATE", 0.05);
        double slowRate = doubleEnv("SLOW_RATE", 0.002);
        int slowMs = intEnv("SLOW_MS", 7000);
        boolean withDeadEndpoint = Boolean.parseBoolean(env("DEAD_ENDPOINT", "true"));
        int drainTimeoutSeconds = intEnv("DRAIN_TIMEOUT_SECONDS", 1800);
        String run = "chaos-" + LocalDateTime.now().format(RUN_ID);

        waitUntilUp();
        project = composeProject();
        log("run %s: %,d events, concurrency %d, kill every ~%.1fs, receiver failRate=%.3f slowRate=%.3f slowMs=%d",
                run, events, concurrency, killIntervalSeconds, failRate, slowRate, slowMs);
        List<String> workerNames = workers(false).stream().map(w -> w.name).sorted().toList();
        if (workerNames.isEmpty()) {
            throw new IllegalStateException("no worker containers found with label " + workerLabel + " in project " + project);
        }
        log("workers: %s", workerNames);

        String apiKey = createTenant(run);
        String healthyPath = "/hooks/" + run;
        Map<String, Object> healthy = createEndpoint(apiKey, receiverUrlForWorkers + healthyPath
                + "?failRate=" + failRate + "&slowRate=" + slowRate + "&slowMs=" + slowMs, List.of("chaos.test"));
        String healthyId = (String) healthy.get("id");
        configureReceiverSecret(healthyPath, (String) healthy.get("secret"));
        String deadPath = "/hooks/" + run + "-dead";
        String deadId = null;
        if (withDeadEndpoint) {
            deadId = (String) createEndpoint(apiKey, receiverUrlForWorkers + deadPath + "?failRate=1", List.of("chaos.dead")).get("id");
            log("also sending 1%% of events to a permanently failing endpoint (%s)", deadPath);
        }

        ChaosMonkey monkey = new ChaosMonkey(killIntervalSeconds, restartDelaySeconds);
        Thread monkeyThread = Thread.ofPlatform().name("chaos-monkey").start(monkey);

        Set<String> acceptedIds = ConcurrentHashMap.newKeySet();
        AtomicLong clientRetries = new AtomicLong();
        AtomicLong rejected = new AtomicLong();
        AtomicInteger published = new AtomicInteger();
        long sendStart = System.nanoTime();
        Semaphore inFlight = new Semaphore(concurrency);
        AtomicBoolean sending = new AtomicBoolean(true);
        Thread progress = Thread.ofPlatform().name("progress").start(() -> {
            while (sending.get()) {
                sleep(5000);
                if (sending.get()) {
                    double seconds = (System.nanoTime() - sendStart) / 1e9;
                    log("published %,d/%,d (%.0f/s), client retries %,d, workers killed %d",
                            published.get(), events, published.get() / seconds, clientRetries.get(), monkey.kills.get());
                }
            }
        });
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < events; i++) {
                inFlight.acquire();
                int sequence = i;
                pool.submit(() -> {
                    try {
                        boolean toDead = withDeadEndpoint && sequence % 100 == 99;
                        String type = toDead ? "chaos.dead" : "chaos.test";
                        String eventId = publishWithRetry(apiKey, run + "-" + sequence, type,
                                "{\"seq\":" + sequence + ",\"run\":\"" + run + "\"}", clientRetries);
                        if (eventId == null) {
                            rejected.incrementAndGet();
                        } else if (!toDead) {
                            acceptedIds.add(eventId);
                        }
                        published.incrementAndGet();
                    } finally {
                        inFlight.release();
                    }
                });
            }
        }
        double sendSeconds = (System.nanoTime() - sendStart) / 1e9;
        sending.set(false);
        progress.interrupt();
        log("all %,d events accepted in %.1fs; stopping the chaos monkey", events, sendSeconds);
        monkey.stop();
        monkeyThread.join();
        startAllWorkers();

        log("waiting for the queue to drain (timeout %ds)", drainTimeoutSeconds);
        long drainStart = System.nanoTime();
        Map<String, Object> stats;
        long lastLog = 0;
        while (true) {
            stats = adminStats(healthyId);
            Map<String, Object> counts = map(stats.get("deliveries"));
            long open = number(counts.get("PENDING")) + number(counts.get("IN_FLIGHT"));
            if (open == 0) {
                break;
            }
            long elapsed = (System.nanoTime() - drainStart) / 1_000_000_000L;
            if (elapsed > drainTimeoutSeconds) {
                log("drain timed out with %,d deliveries still open", open);
                break;
            }
            if (elapsed - lastLog >= 10) {
                lastLog = elapsed;
                log("draining: %,d pending/in flight, %,d delivered", open, number(counts.get("DELIVERED")));
            }
            sleep(2000);
        }
        double totalSeconds = (System.nanoTime() - sendStart) / 1e9;

        Set<String> received = new HashSet<>(Arrays.asList(
                get(receiverUrl + "/_ids?path=" + encode(healthyPath)).body().split("\n")));
        received.remove("");
        Map<String, Object> receiverStats = map(map(json(get(receiverUrl + "/_stats?prefix=" + encode(healthyPath)).body()).get("paths")).get(healthyPath));
        Set<String> lost = new HashSet<>(acceptedIds);
        lost.removeAll(received);
        Set<String> unexpected = new HashSet<>(received);
        unexpected.removeAll(acceptedIds);
        Map<String, Object> counts = map(stats.get("deliveries"));
        long duplicates = number(receiverStats.get("duplicates"));
        long dead = number(counts.get("DEAD"));

        StringBuilder report = new StringBuilder();
        report.append("# Chaos test ").append(run).append("\n\n");
        report.append("## Setup\n\n");
        report.append("- Events published: ").append(fmt(events)).append(" (").append(fmt(acceptedIds.size()))
                .append(" to the endpoint under test").append(withDeadEndpoint ? ", the rest to a permanently failing endpoint" : "").append(")\n");
        report.append("- Workers: ").append(workerNames.size()).append(" (").append(String.join(", ", workerNames)).append(")\n");
        report.append("- Chaos: one random worker killed with SIGKILL every ~").append(killIntervalSeconds)
                .append("s, restarted ").append(restartDelaySeconds).append("s later\n");
        report.append("- Receiver misbehaviour: ").append(pct(failRate)).append(" answered 500, ").append(pct(slowRate))
                .append(" answered after ").append(slowMs).append(" ms (longer than the engine's request timeout)\n");
        report.append("- Machine (Docker host): ").append(machine()).append("\n\n");
        report.append("## Results\n\n");
        report.append("| Measure | Value |\n|---|---|\n");
        report.append("| Events accepted by the API (endpoint under test) | ").append(fmt(acceptedIds.size())).append(" |\n");
        report.append("| Unique event ids received | ").append(fmt(received.size())).append(" |\n");
        report.append("| **Lost** (accepted, never received) | **").append(fmt(lost.size())).append("** |\n");
        report.append("| Duplicate deliveries (allowed, at-least-once) | ").append(fmt(duplicates)).append(" (")
                .append(String.format(Locale.ROOT, "%.3f%%", 100.0 * duplicates / Math.max(1, received.size()))).append(") |\n");
        report.append("| Received but never accepted (must be 0) | ").append(fmt(unexpected.size())).append(" |\n");
        report.append("| Dead-lettered (must be 0) | ").append(fmt(dead)).append(" |\n");
        report.append("| Signature rejections at the receiver (must be 0) | ").append(fmt(number(receiverStats.get("rejectedSignature")))).append(" |\n");
        report.append("| Simulated receiver failures (retried) | ").append(fmt(number(receiverStats.get("failedOnPurpose")))).append(" |\n");
        report.append("| Workers killed | ").append(monkey.kills.get()).append(" |\n");
        report.append("| API requests retried by the client (same Idempotency-Key) | ").append(fmt(clientRetries.get())).append(" |\n");
        report.append("| Requests rejected by the API | ").append(fmt(rejected.get())).append(" |\n");
        report.append("| Time to publish | ").append(String.format(Locale.ROOT, "%.1f s", sendSeconds)).append(" |\n");
        report.append("| Time until fully drained | ").append(String.format(Locale.ROOT, "%.1f s", totalSeconds)).append(" |\n");
        if (deadId != null) {
            Map<String, Object> deadStats = adminStats(deadId);
            Map<String, Object> deadEndpoint = map(((List<?>) deadStats.get("endpoints")).get(0));
            Map<String, Object> deadCounts = map(deadStats.get("deliveries"));
            report.append("\n## The permanently failing endpoint\n\n");
            report.append("Circuit: **").append(deadEndpoint.get("circuit")).append("**, consecutive failures: ")
                    .append(fmt(number(deadEndpoint.get("consecutiveFailures")))).append(", deliveries waiting: ")
                    .append(fmt(number(deadCounts.get("PENDING")) + number(deadCounts.get("IN_FLIGHT"))))
                    .append(", dead-lettered: ").append(fmt(number(deadCounts.get("DEAD")))).append(".\n");
            report.append("Its deliveries wait behind an open circuit instead of taking worker capacity, which is why")
                    .append(" the endpoint under test drained normally.\n");
        }
        boolean passed = lost.isEmpty() && unexpected.isEmpty() && dead == 0 && rejected.get() == 0;
        report.append("\n**").append(passed ? "PASS" : "FAIL").append("**: ")
                .append(passed ? "every accepted event was delivered at least once." : "see the table above.").append("\n");
        if (!lost.isEmpty()) {
            report.append("\nFirst lost ids: ").append(lost.stream().limit(20).toList()).append("\n");
        }
        writeReport("chaos-" + run.substring("chaos-".length()) + ".md", report.toString());
        return passed ? 0 : 1;
    }

    /** Kills a random running worker every interval (keeping at least one alive) and restarts it after a delay. */
    private final class ChaosMonkey implements Runnable {
        private final double intervalSeconds;
        private final double restartDelaySeconds;
        private final AtomicBoolean running = new AtomicBoolean(true);
        private final AtomicInteger kills = new AtomicInteger();
        private final List<Thread> restarts = Collections.synchronizedList(new ArrayList<>());

        ChaosMonkey(double intervalSeconds, double restartDelaySeconds) {
            this.intervalSeconds = intervalSeconds;
            this.restartDelaySeconds = restartDelaySeconds;
        }

        @Override
        public void run() {
            while (running.get()) {
                sleep((long) (intervalSeconds * 1000 * (0.5 + ThreadLocalRandom.current().nextDouble())));
                if (!running.get()) {
                    return;
                }
                try {
                    List<Container> alive = workers(true);
                    if (alive.size() < 2) {
                        continue;
                    }
                    Container victim = alive.get(ThreadLocalRandom.current().nextInt(alive.size()));
                    docker("kill", victim.id);
                    log("killed %s (kill #%d)", victim.name, kills.incrementAndGet());
                    restarts.add(Thread.ofVirtual().start(() -> {
                        sleep((long) (restartDelaySeconds * 1000));
                        try {
                            docker("start", victim.id);
                            log("restarted %s", victim.name);
                        } catch (RuntimeException e) {
                            log("could not restart %s: %s", victim.name, e.getMessage());
                        }
                    }));
                } catch (RuntimeException e) {
                    log("chaos monkey error: %s", e.getMessage());
                }
            }
        }

        void stop() throws InterruptedException {
            running.set(false);
            for (Thread restart : List.copyOf(restarts)) {
                restart.join();
            }
        }
    }

    private String publishWithRetry(String apiKey, String idempotencyKey, String type, String payloadJson, AtomicLong retries) {
        String body = "{\"type\":\"" + type + "\",\"payload\":" + payloadJson + "}";
        long backoffMillis = 100;
        for (int attempt = 1; attempt <= 50; attempt++) {
            try {
                Response response = send(HttpRequest.newBuilder(URI.create(apiUrl + "/events"))
                        .header("Authorization", "Bearer " + apiKey)
                        .header("Idempotency-Key", idempotencyKey)
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(body)));
                if (response.status() == 202) {
                    return (String) json(response.body()).get("eventId");
                }
                if (response.status() != 429 && response.status() < 500) {
                    log("event %s rejected with HTTP %d: %s", idempotencyKey, response.status(), response.body());
                    return null;
                }
            } catch (IOException e) {
                // API restarting or overloaded: retry with the same key, which is safe
            }
            retries.incrementAndGet();
            sleep(backoffMillis);
            backoffMillis = Math.min(backoffMillis * 2, 2000);
        }
        log("event %s: giving up after 50 attempts", idempotencyKey);
        return null;
    }

    // ------------------------------------------------------------- throughput

    private int throughput() throws Exception {
        List<Integer> workerCounts = Arrays.stream(env("TP_WORKERS", "1,2,4").split(","))
                .map(String::trim).map(Integer::parseInt).toList();
        int deliveries = intEnv("TP_DELIVERIES", 20_000);
        int endpointCount = intEnv("TP_ENDPOINTS", 8);
        int concurrency = intEnv("CONCURRENCY", 64);
        String run = "tp-" + LocalDateTime.now().format(RUN_ID);

        waitUntilUp();
        project = composeProject();
        List<Container> allWorkers = workers(false).stream().sorted((a, b) -> a.name.compareTo(b.name)).toList();
        int maxWanted = workerCounts.stream().mapToInt(Integer::intValue).max().orElse(1);
        if (allWorkers.size() < maxWanted) {
            throw new IllegalStateException("need " + maxWanted + " worker containers, found " + allWorkers.size());
        }
        log("run %s: %,d deliveries over %d endpoints, worker counts %s", run, deliveries, endpointCount, workerCounts);

        List<String> rows = new ArrayList<>();
        List<String> cpuSnapshots = new ArrayList<>();
        double baseline = 0;
        for (int workerCount : workerCounts) {
            for (Container worker : allWorkers) {
                docker("stop", worker.id);
            }
            String prefix = "/hooks/" + run + "-w" + workerCount + "/";
            String apiKey = createTenant(run + "-w" + workerCount);
            for (int e = 0; e < endpointCount; e++) {
                createEndpoint(apiKey, receiverUrlForWorkers + prefix + "e" + e, List.of("tp.e" + e));
            }
            log("%d worker(s): queueing %,d deliveries with all workers stopped", workerCount, deliveries);
            Semaphore inFlight = new Semaphore(concurrency);
            AtomicLong retries = new AtomicLong();
            try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
                for (int i = 0; i < deliveries; i++) {
                    inFlight.acquire();
                    int sequence = i;
                    pool.submit(() -> {
                        try {
                            if (publishWithRetry(apiKey, run + "-w" + workerCount + "-" + sequence,
                                    "tp.e" + (sequence % endpointCount), "{\"seq\":" + sequence + "}", retries) == null) {
                                throw new IllegalStateException("event " + sequence + " was rejected");
                            }
                        } finally {
                            inFlight.release();
                        }
                    });
                }
            }
            log("%d worker(s): starting workers and timing the drain", workerCount);
            for (int i = 0; i < workerCount; i++) {
                docker("start", allWorkers.get(i).id);
            }
            long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(15);
            boolean snapshotTaken = false;
            Map<String, Object> total;
            while (true) {
                total = map(json(get(receiverUrl + "/_stats?prefix=" + encode(prefix)).body()).get("total"));
                long unique = number(total.get("unique"));
                if (!snapshotTaken && unique >= deliveries / 2) {
                    snapshotTaken = true;
                    cpuSnapshots.add("### " + workerCount + " worker(s), halfway\n\n```\n" + docker("stats", "--no-stream",
                            "--format", "{{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}").strip() + "\n```\n");
                }
                if (unique >= deliveries || System.nanoTime() > deadline) {
                    break;
                }
                sleep(500);
            }
            long unique = number(total.get("unique"));
            double seconds = Math.max(0.001, (number(total.get("lastAtMillis")) - number(total.get("firstAtMillis"))) / 1000.0);
            double rate = unique / seconds;
            if (baseline == 0) {
                baseline = rate;
            }
            rows.add(String.format(Locale.ROOT, "| %d | %,d | %.1f | %,.0f | %.2fx | %,d |",
                    workerCount, unique, seconds, rate, rate / baseline, number(total.get("duplicates"))));
            log("%d worker(s): %,d deliveries in %.1fs = %,.0f/s", workerCount, unique, seconds, rate);
        }
        startAllWorkers();

        StringBuilder report = new StringBuilder("# Throughput test ").append(run).append("\n\n");
        report.append("Each row: ").append(fmt(deliveries)).append(" deliveries queued with the workers stopped, spread over ")
                .append(endpointCount).append(" endpoints of a mock receiver that always answers 200 at once. Then N")
                .append(" workers are started; the time runs from the first to the last delivery the receiver saw,")
                .append(" so worker startup is not counted.\n\n");
        report.append("- Machine (Docker host): ").append(machine()).append("\n\n");
        report.append("| Workers | Deliveries | Seconds | Deliveries/s | vs 1 worker | Duplicates |\n|---|---|---|---|---|---|\n");
        rows.forEach(row -> report.append(row).append('\n'));
        report.append("\n## CPU use halfway through each run\n\n");
        report.append("If adding workers stops helping, the container near 100% CPU (or the one with the busiest disk)")
                .append(" is the bottleneck. With PostgreSQL as the queue it is usually the database: every delivery")
                .append(" costs a claim update, a result update and an attempt insert, each a WAL write.\n\n");
        cpuSnapshots.forEach(snapshot -> report.append(snapshot).append('\n'));
        writeReport("throughput-" + run.substring("tp-".length()) + ".md", report.toString());
        return 0;
    }

    // ------------------------------------------------------------ API helpers

    private void waitUntilUp() {
        waitFor(apiUrl + "/actuator/health", "API");
        waitFor(receiverUrl + "/_health", "receiver");
    }

    private void waitFor(String url, String name) {
        long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(5);
        while (System.nanoTime() < deadline) {
            try {
                if (get(url).status() == 200) {
                    return;
                }
            } catch (IOException e) {
                // not up yet
            }
            sleep(1000);
        }
        throw new IllegalStateException(name + " did not become healthy at " + url);
    }

    private String createTenant(String name) throws IOException {
        Response response = send(HttpRequest.newBuilder(URI.create(apiUrl + "/admin/tenants"))
                .header("Authorization", "Bearer " + adminToken)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("{\"name\":\"" + name + "\"}")));
        expect(response, 201, "create tenant");
        return (String) json(response.body()).get("apiKey");
    }

    private Map<String, Object> createEndpoint(String apiKey, String url, List<String> eventTypes) throws IOException {
        StringBuilder types = new StringBuilder("[");
        for (int i = 0; i < eventTypes.size(); i++) {
            types.append(i == 0 ? "" : ",").append('"').append(eventTypes.get(i)).append('"');
        }
        types.append(']');
        Response response = send(HttpRequest.newBuilder(URI.create(apiUrl + "/endpoints"))
                .header("Authorization", "Bearer " + apiKey)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("{\"url\":\"" + url + "\",\"eventTypes\":" + types + "}")));
        expect(response, 201, "create endpoint " + url);
        return json(response.body());
    }

    private void configureReceiverSecret(String path, String secret) throws IOException {
        Response response = send(HttpRequest.newBuilder(URI.create(receiverUrl + "/_secrets?path=" + encode(path)))
                .PUT(HttpRequest.BodyPublishers.ofString(secret)));
        expect(response, 204, "configure receiver secret");
    }

    private Map<String, Object> adminStats(String endpointId) throws IOException {
        Response response = send(HttpRequest.newBuilder(URI.create(apiUrl + "/admin/stats?endpointId=" + endpointId))
                .header("Authorization", "Bearer " + adminToken)
                .GET());
        expect(response, 200, "admin stats");
        return json(response.body());
    }

    private record Response(int status, String body) {
    }

    private Response get(String url) throws IOException {
        return send(HttpRequest.newBuilder(URI.create(url)).GET());
    }

    private Response send(HttpRequest.Builder request) throws IOException {
        try {
            HttpResponse<String> response = http.send(request.timeout(Duration.ofSeconds(30)).build(),
                    HttpResponse.BodyHandlers.ofString());
            return new Response(response.statusCode(), response.body());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("interrupted", e);
        }
    }

    private static void expect(Response response, int status, String what) {
        if (response.status() != status) {
            throw new IllegalStateException(what + ": expected HTTP " + status + " but got " + response.status()
                    + ": " + response.body());
        }
    }

    // --------------------------------------------------------- Docker helpers

    private record Container(String id, String name, String state) {
    }

    private List<Container> workers(boolean runningOnly) {
        List<String> args = new ArrayList<>(List.of("ps", "--no-trunc", "--filter", "label=" + workerLabel,
                "--filter", "label=com.docker.compose.project=" + project, "--format", "{{.ID}}\t{{.Names}}\t{{.State}}"));
        if (!runningOnly) {
            args.add(1, "-a");
        }
        List<Container> containers = new ArrayList<>();
        for (String line : docker(args.toArray(String[]::new)).split("\n")) {
            String[] parts = line.trim().split("\t");
            if (parts.length == 3) {
                containers.add(new Container(parts[0], parts[1], parts[2]));
            }
        }
        return containers;
    }

    private void startAllWorkers() {
        for (Container worker : workers(false)) {
            if (!worker.state.equals("running")) {
                docker("start", worker.id);
                log("started %s", worker.name);
            }
        }
    }

    /** The Compose project this container belongs to, so only this stack's workers are touched. */
    private String composeProject() {
        String configured = System.getenv("COMPOSE_PROJECT_NAME");
        if (configured != null && !configured.isBlank()) {
            return configured;
        }
        String self = System.getenv("HOSTNAME");
        String label = docker("inspect", "--format", "{{ index .Config.Labels \"com.docker.compose.project\" }}", self).trim();
        if (label.isEmpty() || label.equals("<no value>")) {
            throw new IllegalStateException("cannot find the Compose project; set COMPOSE_PROJECT_NAME");
        }
        return label;
    }

    private String machine() {
        try {
            String[] info = docker("info", "--format",
                    "{{.OperatingSystem}}|{{.NCPU}}|{{.MemTotal}}|{{.ServerVersion}}|{{.Architecture}}").trim().split("\\|");
            double memoryGb = Long.parseLong(info[2]) / 1024.0 / 1024 / 1024;
            return String.format(Locale.ROOT, "%s, %s CPUs, %.1f GB RAM available to Docker, Docker %s, %s",
                    info[0], info[1], memoryGb, info[3], info[4]);
        } catch (RuntimeException e) {
            return "unknown (" + e.getMessage() + ")";
        }
    }

    private static String docker(String... args) {
        List<String> command = new ArrayList<>();
        command.add("docker");
        command.addAll(List.of(args));
        try {
            Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
            String output;
            try (InputStream in = process.getInputStream()) {
                output = new String(in.readAllBytes(), StandardCharsets.UTF_8);
            }
            if (process.waitFor() != 0) {
                throw new IllegalStateException(String.join(" ", command) + " failed: " + output.strip());
            }
            return output;
        } catch (IOException e) {
            throw new IllegalStateException("cannot run docker (is the Docker socket mounted?): " + e.getMessage(), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted", e);
        }
    }

    // ------------------------------------------------------------- utilities

    private void writeReport(String fileName, String markdown) throws IOException {
        System.out.println("\n" + markdown);
        Files.createDirectories(resultsDir);
        Path file = resultsDir.resolve(fileName);
        Files.writeString(file, markdown);
        log("report written to %s", file);
    }

    private void log(String format, Object... args) {
        double seconds = (System.nanoTime() - startNanos) / 1e9;
        System.out.printf(Locale.ROOT, "[%7.1fs] %s%n", seconds, String.format(Locale.ROOT, format, args));
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }

    private static int intEnv(String name, int fallback) {
        return Integer.parseInt(env(name, Integer.toString(fallback)));
    }

    private static double doubleEnv(String name, double fallback) {
        return Double.parseDouble(env(name, Double.toString(fallback)));
    }

    private static String encode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8);
    }

    private static String fmt(long value) {
        return String.format(Locale.ROOT, "%,d", value);
    }

    private static String pct(double fraction) {
        return String.format(Locale.ROOT, "%.1f%%", fraction * 100);
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> map(Object value) {
        return value instanceof Map<?, ?> m ? (Map<String, Object>) m : Map.of();
    }

    private static long number(Object value) {
        return value instanceof Number n ? n.longValue() : 0L;
    }

    /** Parses a JSON object. Small and strict enough for this tool's own API responses. */
    static Map<String, Object> json(String text) {
        Object value = new JsonParser(text).parse();
        if (!(value instanceof Map<?, ?>)) {
            throw new IllegalArgumentException("expected a JSON object but got: " + text);
        }
        return map(value);
    }

    private static final class JsonParser {
        private final String s;
        private int i;

        JsonParser(String s) {
            this.s = s;
        }

        Object parse() {
            Object value = value();
            skipSpace();
            if (i != s.length()) {
                throw error("trailing characters");
            }
            return value;
        }

        private Object value() {
            skipSpace();
            if (i >= s.length()) {
                throw error("unexpected end");
            }
            char c = s.charAt(i);
            return switch (c) {
                case '{' -> object();
                case '[' -> array();
                case '"' -> string();
                case 't' -> literal("true", Boolean.TRUE);
                case 'f' -> literal("false", Boolean.FALSE);
                case 'n' -> literal("null", null);
                default -> numberValue();
            };
        }

        private Map<String, Object> object() {
            Map<String, Object> result = new LinkedHashMap<>();
            i++;
            skipSpace();
            if (peek() == '}') {
                i++;
                return result;
            }
            while (true) {
                skipSpace();
                String key = string();
                skipSpace();
                expectChar(':');
                result.put(key, value());
                skipSpace();
                if (peek() == ',') {
                    i++;
                } else {
                    expectChar('}');
                    return result;
                }
            }
        }

        private List<Object> array() {
            List<Object> result = new ArrayList<>();
            i++;
            skipSpace();
            if (peek() == ']') {
                i++;
                return result;
            }
            while (true) {
                result.add(value());
                skipSpace();
                if (peek() == ',') {
                    i++;
                } else {
                    expectChar(']');
                    return result;
                }
            }
        }

        private String string() {
            expectChar('"');
            StringBuilder out = new StringBuilder();
            while (true) {
                if (i >= s.length()) {
                    throw error("unterminated string");
                }
                char c = s.charAt(i++);
                if (c == '"') {
                    return out.toString();
                }
                if (c != '\\') {
                    out.append(c);
                    continue;
                }
                char e = s.charAt(i++);
                switch (e) {
                    case 'n' -> out.append('\n');
                    case 't' -> out.append('\t');
                    case 'r' -> out.append('\r');
                    case 'b' -> out.append('\b');
                    case 'f' -> out.append('\f');
                    case 'u' -> {
                        out.append((char) Integer.parseInt(s.substring(i, i + 4), 16));
                        i += 4;
                    }
                    default -> out.append(e);
                }
            }
        }

        private Object numberValue() {
            int start = i;
            while (i < s.length() && "+-0123456789.eE".indexOf(s.charAt(i)) >= 0) {
                i++;
            }
            String token = s.substring(start, i);
            if (token.isEmpty()) {
                throw error("unexpected character '" + s.charAt(start) + "'");
            }
            return token.contains(".") || token.contains("e") || token.contains("E")
                    ? (Object) Double.parseDouble(token) : (Object) Long.parseLong(token);
        }

        private Object literal(String word, Object value) {
            if (!s.startsWith(word, i)) {
                throw error("expected " + word);
            }
            i += word.length();
            return value;
        }

        private void expectChar(char c) {
            if (peek() != c) {
                throw error("expected '" + c + "'");
            }
            i++;
        }

        private char peek() {
            return i < s.length() ? s.charAt(i) : '\0';
        }

        private void skipSpace() {
            while (i < s.length() && Character.isWhitespace(s.charAt(i))) {
                i++;
            }
        }

        private IllegalArgumentException error(String message) {
            return new IllegalArgumentException("JSON " + message + " at position " + i);
        }
    }
}
