package dev.khuzaima.webhooks.delivery;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;

import com.fasterxml.jackson.databind.JsonNode;
import dev.khuzaima.webhooks.IntegrationTestBase;
import dev.khuzaima.webhooks.support.TestApi.Response;
import dev.khuzaima.webhooks.support.TestApi.TenantInfo;
import dev.khuzaima.webhooks.support.TestReceiver;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class DeadLetterReplayIntegrationTest extends IntegrationTestBase {

    private TestReceiver receiver;

    @BeforeEach
    void startReceiver() {
        receiver = TestReceiver.start();
    }

    @AfterEach
    void stopReceiver() {
        receiver.close();
    }

    /** Keeps running the worker until the event's delivery reaches {@code status}. */
    private void runUntil(DeliveryWorker worker, UUID eventId, String status) {
        await().atMost(Duration.ofSeconds(15)).pollInterval(Duration.ofMillis(20)).until(() -> {
            worker.runOnce();
            return status.equals(deliveryStatus(eventId));
        });
    }

    @Test
    void afterMaxAttemptsADeliveryIsDeadLetteredAndCanBeReplayedOnceTheEndpointIsFixed() {
        receiver.respondWith((request, call) -> 500);
        TenantInfo tenant = api.createTenant("acme");
        api.createEndpoint(tenant.apiKey(), receiver.url("/broken"), List.of());
        UUID eventId = api.publishOk(tenant.apiKey(), "k1", "order.paid", Map.of("orderId", 7));
        DeliveryWorker worker = newWorker("worker-1");

        runUntil(worker, eventId, "DEAD");

        assertEquals(3, receiver.requests().size(), "max-attempts is 3 in the test profile");
        assertEquals(3, count("SELECT count(*) FROM delivery_attempts WHERE http_status = 500"));
        Response deadLetters = api.get("/admin/dead-letters", api.adminToken());
        assertEquals(200, deadLetters.status());
        assertEquals(1, deadLetters.body().size());
        JsonNode dead = deadLetters.body().get(0);
        assertEquals(eventId.toString(), dead.get("eventId").asText());
        assertEquals("order.paid", dead.get("eventType").asText());
        assertEquals(3, dead.get("attempts").asInt());
        assertEquals(500, dead.get("lastHttpStatus").asInt());
        UUID deliveryId = UUID.fromString(dead.get("deliveryId").asText());

        receiver.respondWith((request, call) -> 200);
        Response replay = api.post("/admin/deliveries/" + deliveryId + "/replay", api.adminToken(), null);

        assertEquals(202, replay.status());
        assertEquals("PENDING", deliveryStatus(eventId));
        assertEquals(0, count("SELECT attempt_count FROM deliveries"), "a replay gets a fresh attempt budget");
        runUntil(worker, eventId, "DELIVERED");
        Response details = api.get("/admin/deliveries/" + deliveryId, api.adminToken());
        assertEquals("DELIVERED", details.body().get("delivery").get("status").asText());
        assertEquals(4, details.body().get("attempts").size(), "the history before the replay is kept");
        assertEquals(0, api.get("/admin/dead-letters", api.adminToken()).body().size());
    }

    @Test
    void bulkReplayRequeuesDeadLettersOptionallyForOneEndpoint() {
        TenantInfo tenant = api.createTenant("acme");
        UUID first = api.createEndpoint(tenant.apiKey(), receiver.url("/a"), List.of()).id();
        UUID second = api.createEndpoint(tenant.apiKey(), receiver.url("/b"), List.of()).id();
        seedDeliveries(tenant.id(), first, 5, "a");
        seedDeliveries(tenant.id(), second, 3, "b");
        jdbc.sql("UPDATE deliveries SET status = 'DEAD', dead_at = now(), attempt_count = 3, last_error = 'HTTP 500'")
                .update();

        Response onlyFirst = api.post("/admin/dead-letters/replay", api.adminToken(), Map.of("endpointId", first.toString()));

        assertEquals(200, onlyFirst.status());
        assertEquals(5, onlyFirst.body().get("replayed").asInt());
        assertEquals(5, count("SELECT count(*) FROM deliveries WHERE status = 'PENDING' AND attempt_count = 0 AND endpoint_id = ?", first));
        assertEquals(3, count("SELECT count(*) FROM deliveries WHERE status = 'DEAD'"));

        Response everythingElse = api.post("/admin/dead-letters/replay", api.adminToken(), null);

        assertEquals(3, everythingElse.body().get("replayed").asInt());
        assertEquals(0, count("SELECT count(*) FROM deliveries WHERE status = 'DEAD'"));
    }

    @Test
    void onlyFinishedDeliveriesCanBeReplayed() {
        TenantInfo tenant = api.createTenant("acme");
        UUID endpoint = api.createEndpoint(tenant.apiKey(), receiver.url("/a"), List.of()).id();
        seedDeliveries(tenant.id(), endpoint, 1, "a");
        UUID pending = jdbc.sql("SELECT id FROM deliveries").query(UUID.class).single();

        Response stillQueued = api.post("/admin/deliveries/" + pending + "/replay", api.adminToken(), null);
        Response unknown = api.post("/admin/deliveries/" + UUID.randomUUID() + "/replay", api.adminToken(), null);
        Response malformed = api.post("/admin/deliveries/not-a-uuid/replay", api.adminToken(), null);
        Response badLimit = api.post("/admin/dead-letters/replay", api.adminToken(), Map.of("limit", 0));

        assertEquals(409, stillQueued.status());
        assertEquals("not_replayable", stillQueued.text("code"));
        assertEquals(404, unknown.status());
        assertEquals(400, malformed.status());
        assertEquals(400, badLimit.status());
    }
}
