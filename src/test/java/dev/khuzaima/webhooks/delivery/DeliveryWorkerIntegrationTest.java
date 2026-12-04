package dev.khuzaima.webhooks.delivery;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import dev.khuzaima.webhooks.IntegrationTestBase;
import dev.khuzaima.webhooks.signing.WebhookVerifier;
import dev.khuzaima.webhooks.support.TestApi.EndpointInfo;
import dev.khuzaima.webhooks.support.TestApi.TenantInfo;
import dev.khuzaima.webhooks.support.TestReceiver;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** End to end: event in through the API, signed HTTP request out to a real local server. */
class DeliveryWorkerIntegrationTest extends IntegrationTestBase {

    private TestReceiver receiver;

    @BeforeEach
    void startReceiver() {
        receiver = TestReceiver.start();
    }

    @AfterEach
    void stopReceiver() {
        receiver.close();
    }

    private static void verifySignature(TestReceiver.Request request, String secret) {
        WebhookVerifier.verify(List.of(secret), request.header("webhook-id"), request.header("webhook-timestamp"),
                request.header("webhook-signature"), request.body(), Instant.now(), Duration.ofMinutes(5));
    }

    @Test
    void deliversASignedWebhookThatTheReceiverCanVerify() throws Exception {
        TenantInfo tenant = api.createTenant("acme");
        EndpointInfo endpoint = api.createEndpoint(tenant.apiKey(), receiver.url("/hooks/orders"), List.of());
        UUID eventId = api.publishOk(tenant.apiKey(), "k1", "order.paid", Map.of("orderId", 42));

        assertEquals(1, newWorker("worker-1").runOnce());

        assertEquals(1, receiver.requests().size());
        TestReceiver.Request request = receiver.requests().get(0);
        assertEquals("/hooks/orders", request.path());
        assertEquals(eventId.toString(), request.header("webhook-id"));
        assertDoesNotThrow(() -> verifySignature(request, endpoint.secret()));
        JsonNode body = objectMapper.readTree(request.body());
        assertEquals(eventId.toString(), body.get("id").asText());
        assertEquals("order.paid", body.get("type").asText());
        assertEquals(42, body.get("data").get("orderId").asInt());
        assertEquals("DELIVERED", deliveryStatus(eventId));
        assertEquals(1, count("""
                SELECT count(*) FROM delivery_attempts
                WHERE http_status = 200 AND attempt_number = 1 AND worker_id = 'worker-1' AND error IS NULL
                """));
    }

    @Test
    void aFailedAttemptIsRetriedAfterABackoffAndEveryAttemptIsLogged() {
        receiver.respondWith((request, call) -> call == 1 ? 500 : 200);
        TenantInfo tenant = api.createTenant("acme");
        api.createEndpoint(tenant.apiKey(), receiver.url("/flaky"), List.of());
        UUID eventId = api.publishOk(tenant.apiKey(), "k1", "order.paid", Map.of("orderId", 1));
        DeliveryWorker worker = newWorker("worker-1");

        assertEquals(1, worker.runOnce());
        assertEquals("PENDING", deliveryStatus(eventId));
        assertEquals(1, count("SELECT count(*) FROM deliveries WHERE next_attempt_at > updated_at AND last_http_status = 500"),
                "the retry is scheduled in the future");

        await().atMost(Duration.ofSeconds(5)).until(() -> worker.runOnce() > 0);

        assertEquals("DELIVERED", deliveryStatus(eventId));
        List<Integer> statuses = jdbc.sql("SELECT http_status FROM delivery_attempts ORDER BY attempt_number")
                .query(Integer.class).list();
        assertEquals(List.of(500, 200), statuses);
        assertTrue(jdbc.sql("SELECT error FROM delivery_attempts WHERE attempt_number = 1")
                .query(String.class).single().startsWith("HTTP 500"));
        assertTrue(jdbc.sql("SELECT last_error IS NULL FROM deliveries").query(Boolean.class).single(),
                "a successful retry clears the last error");
        Set<String> ids = receiver.requests().stream().map(r -> r.header("webhook-id")).collect(Collectors.toSet());
        assertEquals(Set.of(eventId.toString()), ids, "every attempt carries the same webhook-id");
    }

    @Test
    void duringASecretRotationBothSecretsSign() {
        TenantInfo tenant = api.createTenant("acme");
        EndpointInfo endpoint = api.createEndpoint(tenant.apiKey(), receiver.url("/hook"), List.of());
        String newSecret = api.post("/endpoints/" + endpoint.id() + "/rotate-secret", tenant.apiKey(), null).text("secret");
        api.publishOk(tenant.apiKey(), "k1", "order.paid", Map.of());

        newWorker("worker-1").runOnce();

        TestReceiver.Request request = receiver.requests().get(0);
        assertEquals(2, request.header("webhook-signature").split(" ").length);
        assertDoesNotThrow(() -> verifySignature(request, endpoint.secret()), "receivers still on the old secret keep working");
        assertDoesNotThrow(() -> verifySignature(request, newSecret), "receivers already on the new secret work too");
    }

    @Test
    void aReceiverThatTakesTooLongCountsAsAFailedAttempt() {
        receiver.respondWith((request, call) -> {
            Thread.sleep(2500);
            return 200;
        });
        TenantInfo tenant = api.createTenant("acme");
        api.createEndpoint(tenant.apiKey(), receiver.url("/slow"), List.of());
        UUID eventId = api.publishOk(tenant.apiKey(), "k1", "order.paid", Map.of());

        newWorker("worker-1").runOnce();

        assertEquals("PENDING", deliveryStatus(eventId));
        assertTrue(jdbc.sql("SELECT last_error FROM deliveries").query(String.class).single().contains("timed out"));
        assertTrue(jdbc.sql("SELECT last_http_status IS NULL FROM deliveries").query(Boolean.class).single(),
                "a timeout has no HTTP status");
    }

    @Test
    void twoWorkersRunningTogetherDeliverEveryEventExactlyOnce() {
        receiver.respondWith((request, call) -> {
            Thread.sleep(20);
            return 200;
        });
        TenantInfo tenant = api.createTenant("acme");
        for (String path : List.of("/a", "/b", "/c")) {
            api.createEndpoint(tenant.apiKey(), receiver.url(path), List.of());
        }
        for (int i = 0; i < 200; i++) {
            api.publishOk(tenant.apiKey(), "event-" + i, "order.paid", Map.of("n", i));
        }
        DeliveryWorker first = newWorker("worker-1");
        DeliveryWorker second = newWorker("worker-2");

        try {
            first.start();
            second.start();
            await().atMost(Duration.ofSeconds(60))
                    .until(() -> count("SELECT count(*) FROM deliveries WHERE status = 'DELIVERED'") == 600);
        } finally {
            first.stop();
            second.stop();
        }

        assertEquals(600, receiver.requests().size(), "with no failures, nothing may be sent twice");
        Set<String> unique = receiver.requests().stream()
                .map(r -> r.path() + " " + r.header("webhook-id")).collect(Collectors.toSet());
        assertEquals(600, unique.size());
        List<String> workers = jdbc.sql("SELECT DISTINCT worker_id FROM delivery_attempts ORDER BY worker_id")
                .query(String.class).list();
        assertEquals(List.of("worker-1", "worker-2"), workers, "both workers took part");
    }
}