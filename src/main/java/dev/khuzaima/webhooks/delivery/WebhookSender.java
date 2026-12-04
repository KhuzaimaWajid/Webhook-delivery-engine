package dev.khuzaima.webhooks.delivery;

import dev.khuzaima.webhooks.security.UnsafeUrlException;
import dev.khuzaima.webhooks.security.UrlPolicy;
import java.io.IOException;
import java.net.ConnectException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpConnectTimeoutException;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Sends one webhook POST with the JDK HTTP client and classifies the outcome.
 * Only 2xx counts as delivered. Redirects are not followed (a redirect to an
 * internal address would bypass the SSRF check).
 *
 * The whole attempt (connect + headers + body) has one hard deadline, because the
 * client's own request timeout stops at the response headers: a receiver that
 * sends headers and then drips the body could otherwise hold a worker forever.
 */
public class WebhookSender {

    public static final String USER_AGENT = "webhook-delivery-engine/1.0";

    private final HttpClient client;
    private final UrlPolicy urlPolicy;
    private final Duration requestTimeout;
    private final Duration totalDeadline;
    private final int maxResponseBytes;
    private final Clock clock;

    public WebhookSender(HttpClient client, UrlPolicy urlPolicy, Duration connectTimeout, Duration requestTimeout,
                         int maxResponseBytes, Clock clock) {
        this.client = client;
        this.urlPolicy = urlPolicy;
        this.requestTimeout = requestTimeout;
        this.totalDeadline = connectTimeout.plus(requestTimeout);
        this.maxResponseBytes = maxResponseBytes;
        this.clock = clock;
    }

    public static HttpClient newHttpClient(Duration connectTimeout) {
        return HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(connectTimeout)
                .followRedirects(HttpClient.Redirect.NEVER)
                .build();
    }

    public SendResult send(String url, Map<String, String> headers, byte[] body) {
        long start = System.nanoTime();
        URI uri;
        try {
            uri = urlPolicy.parse(url);
            urlPolicy.checkDestination(uri);
        } catch (UnsafeUrlException e) {
            return SendResult.failed(null, elapsedMillis(start), "blocked: " + e.getMessage(), null);
        }
        HttpRequest.Builder request = HttpRequest.newBuilder(uri)
                .timeout(requestTimeout)
                .header("Content-Type", "application/json")
                .header("User-Agent", USER_AGENT)
                .POST(HttpRequest.BodyPublishers.ofByteArray(body));
        headers.forEach(request::header);

        CompletableFuture<HttpResponse<String>> future =
                client.sendAsync(request.build(), responseInfo -> new CappedBodySubscriber(maxResponseBytes));
        try {
            HttpResponse<String> response = future.get(totalDeadline.toMillis(), TimeUnit.MILLISECONDS);
            long latency = elapsedMillis(start);
            int status = response.statusCode();
            if (status >= 200 && status < 300) {
                return SendResult.delivered(status, latency);
            }
            Duration retryAfter = (status == 429 || status == 503)
                    ? parseRetryAfter(response.headers().firstValue("Retry-After").orElse(null), clock.instant())
                    : null;
            return SendResult.failed(status, latency, describeStatus(status, response.body()), retryAfter);
        } catch (TimeoutException e) {
            future.cancel(true);
            return SendResult.failed(null, elapsedMillis(start), "timed out after " + totalDeadline.toMillis() + " ms", null);
        } catch (InterruptedException e) {
            future.cancel(true);
            Thread.currentThread().interrupt();
            return SendResult.failed(null, elapsedMillis(start), "interrupted: worker is shutting down", null);
        } catch (ExecutionException e) {
            return SendResult.failed(null, elapsedMillis(start), describeFailure(e.getCause()), null);
        }
    }

    /** Retry-After is either a number of seconds or an HTTP date (RFC 9110). */
    static Duration parseRetryAfter(String value, Instant now) {
        if (value == null || value.isBlank()) {
            return null;
        }
        String trimmed = value.trim();
        try {
            long seconds = Long.parseLong(trimmed);
            return seconds >= 0 ? Duration.ofSeconds(seconds) : null;
        } catch (NumberFormatException notSeconds) {
            try {
                Instant at = ZonedDateTime.parse(trimmed, DateTimeFormatter.RFC_1123_DATE_TIME).toInstant();
                Duration wait = Duration.between(now, at);
                return wait.isNegative() ? Duration.ZERO : wait;
            } catch (DateTimeParseException notADate) {
                return null;
            }
        }
    }

    private static String describeStatus(int status, String body) {
        String snippet = body == null ? "" : body.replaceAll("[\\p{Cntrl}&&[^\\t]]", " ").strip();
        return snippet.isEmpty() ? "HTTP " + status : "HTTP " + status + ": " + snippet;
    }

    private static String describeFailure(Throwable cause) {
        if (cause instanceof HttpConnectTimeoutException) {
            return "timed out while connecting";
        }
        if (cause instanceof HttpTimeoutException) {
            return "timed out waiting for a response";
        }
        if (cause instanceof ConnectException) {
            return "connection failed: " + messageOf(cause);
        }
        if (cause instanceof IOException) {
            return "I/O error: " + messageOf(cause);
        }
        return "unexpected error: " + messageOf(cause);
    }

    private static String messageOf(Throwable throwable) {
        Throwable root = throwable;
        while (root.getCause() != null && root.getCause() != root) {
            root = root.getCause();
        }
        String message = root.getMessage();
        return root.getClass().getSimpleName() + (message == null ? "" : " (" + message + ")");
    }

    private static long elapsedMillis(long startNanos) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
    }
}
