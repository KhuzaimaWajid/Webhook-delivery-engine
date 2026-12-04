package dev.khuzaima.webhooks.support;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.MissingNode;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpHeaders;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/** Small HTTP client for calling the running application from tests. */
public final class TestApi {

    private final String baseUrl;
    private final ObjectMapper json;
    private final String adminToken;
    private final HttpClient http = HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(5))
            .build();

    public TestApi(String baseUrl, ObjectMapper json, String adminToken) {
        this.baseUrl = baseUrl;
        this.json = json;
        this.adminToken = adminToken;
    }

    public record Response(int status, JsonNode body, HttpHeaders headers, String rawBody) {

        public String header(String name) {
            return headers.firstValue(name).orElse(null);
        }

        public String text(String field) {
            JsonNode node = body.get(field);
            return node == null || node.isNull() ? null : node.asText();
        }
    }

    public record TenantInfo(UUID id, String apiKey) {
    }

    public record EndpointInfo(UUID id, String url, String secret) {
    }

    public String adminToken() {
        return adminToken;
    }

    public Response get(String path, String bearerToken) {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(baseUrl + path)).GET();
        return send(request, bearerToken, Map.of());
    }

    public Response post(String path, String bearerToken, Object body) {
        return post(path, bearerToken, body, Map.of());
    }

    /** Posts {@code body} as JSON. A String body is sent as-is, so tests can send malformed JSON. */
    public Response post(String path, String bearerToken, Object body, Map<String, String> headers) {
        String payload;
        try {
            payload = body == null ? "" : body instanceof String raw ? raw : json.writeValueAsString(body);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("cannot serialize request body", e);
        }
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(baseUrl + path))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(payload));
        return send(request, bearerToken, headers);
    }

    public TenantInfo createTenant(String name) {
        Response response = post("/admin/tenants", adminToken, Map.of("name", name));
        expectStatus(response, 201);
        return new TenantInfo(UUID.fromString(response.text("id")), response.text("apiKey"));
    }

    public EndpointInfo createEndpoint(String apiKey, String url, List<String> eventTypes) {
        Response response = post("/endpoints", apiKey, Map.of("url", url, "eventTypes", eventTypes));
        expectStatus(response, 201);
        return new EndpointInfo(UUID.fromString(response.text("id")), response.text("url"), response.text("secret"));
    }

    public Response publish(String apiKey, String idempotencyKey, String type, Object payload) {
        return post("/events", apiKey, Map.of("type", type, "payload", payload),
                Map.of("Idempotency-Key", idempotencyKey));
    }

    public UUID publishOk(String apiKey, String idempotencyKey, String type, Object payload) {
        Response response = publish(apiKey, idempotencyKey, type, payload);
        expectStatus(response, 202);
        return UUID.fromString(response.text("eventId"));
    }

    public static void expectStatus(Response response, int expected) {
        if (response.status() != expected) {
            throw new AssertionError("expected HTTP " + expected + " but got " + response.status()
                    + " with body: " + response.rawBody());
        }
    }

    private Response send(HttpRequest.Builder request, String bearerToken, Map<String, String> headers) {
        if (bearerToken != null) {
            request.header("Authorization", "Bearer " + bearerToken);
        }
        headers.forEach(request::header);
        request.timeout(Duration.ofSeconds(10));
        try {
            HttpResponse<String> response = http.send(request.build(), HttpResponse.BodyHandlers.ofString());
            String raw = response.body();
            JsonNode body = raw == null || raw.isBlank() ? MissingNode.getInstance() : json.readTree(raw);
            return new Response(response.statusCode(), body, response.headers(), raw);
        } catch (IOException e) {
            throw new IllegalStateException("request failed: " + e.getMessage(), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted", e);
        }
    }
}
