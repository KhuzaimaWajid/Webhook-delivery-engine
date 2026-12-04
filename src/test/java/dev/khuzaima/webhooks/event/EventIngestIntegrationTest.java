package dev.khuzaima.webhooks.event;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.khuzaima.webhooks.IntegrationTestBase;
import dev.khuzaima.webhooks.support.TestApi.Response;
import dev.khuzaima.webhooks.support.TestApi.TenantInfo;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;

class EventIngestIntegrationTest extends IntegrationTestBase {

    @Test
    void acceptsAnEventAndCreatesOneDeliveryPerSubscribedEndpoint() {
        TenantInfo tenant = api.createTenant("acme");
        api.createEndpoint(tenant.apiKey(), "http://localhost:9/all", List.of());
        api.createEndpoint(tenant.apiKey(), "http://localhost:9/orders", List.of("order.paid"));
        api.createEndpoint(tenant.apiKey(), "http://localhost:9/users", List.of("user.signed_up"));

        Response response = api.publish(tenant.apiKey(), "key-1", "order.paid", Map.of("orderId", 42));

        assertEquals(202, response.status());
        assertEquals(2, response.body().get("deliveries").asInt());
        assertFalse(response.body().get("replayed").asBoolean());
        assertEquals("false", response.header("Idempotent-Replayed"));
        UUID eventId = UUID.fromString(response.text("eventId"));
        assertEquals(7, eventId.version(), "event ids are time-ordered UUIDv7");
        assertEquals(1, count("SELECT count(*) FROM events WHERE id = ?", eventId));
        assertEquals(2, count("SELECT count(*) FROM deliveries WHERE event_id = ? AND status = 'PENDING'", eventId));
    }

    @Test
    void sameIdempotencyKeyReturnsTheOriginalEventInsteadOfADuplicate() {
        TenantInfo tenant = api.createTenant("acme");
        api.createEndpoint(tenant.apiKey(), "http://localhost:9/hook", List.of());

        Response first = api.publish(tenant.apiKey(), "order-42-paid", "order.paid", Map.of("orderId", 42));
        Response retry = api.publish(tenant.apiKey(), "order-42-paid", "order.paid", Map.of("orderId", 42));

        assertEquals(202, first.status());
        assertEquals(202, retry.status());
        assertEquals(first.text("eventId"), retry.text("eventId"));
        assertTrue(retry.body().get("replayed").asBoolean());
        assertEquals("true", retry.header("Idempotent-Replayed"));
        assertEquals(1, retry.body().get("deliveries").asInt());
        assertEquals(1, count("SELECT count(*) FROM events"));
        assertEquals(1, count("SELECT count(*) FROM deliveries"));
    }

    @Test
    void concurrentRetriesWithTheSameKeyCreateExactlyOneEvent() throws Exception {
        TenantInfo tenant = api.createTenant("acme");
        api.createEndpoint(tenant.apiKey(), "http://localhost:9/hook", List.of());
        int requests = 12;
        CountDownLatch start = new CountDownLatch(1);
        List<Future<Response>> futures = new ArrayList<>();
        try (ExecutorService pool = Executors.newFixedThreadPool(requests)) {
            for (int i = 0; i < requests; i++) {
                futures.add(pool.submit(() -> {
                    start.await();
                    return api.publish(tenant.apiKey(), "same-key", "order.paid", Map.of("orderId", 7));
                }));
            }
            start.countDown();
            Set<String> eventIds = new HashSet<>();
            int notReplayed = 0;
            for (Future<Response> future : futures) {
                Response response = future.get();
                assertEquals(202, response.status(), response.rawBody());
                eventIds.add(response.text("eventId"));
                if (!response.body().get("replayed").asBoolean()) {
                    notReplayed++;
                }
            }
            assertEquals(1, eventIds.size(), "every retry must get the same event id");
            assertEquals(1, notReplayed, "exactly one request creates the event");
        }
        assertEquals(1, count("SELECT count(*) FROM events"));
        assertEquals(1, count("SELECT count(*) FROM deliveries"));
    }

    @Test
    void reusingAKeyForADifferentEventIsRejected() {
        TenantInfo tenant = api.createTenant("acme");
        api.publishOk(tenant.apiKey(), "key-1", "order.paid", Map.of("orderId", 1));

        Response differentPayload = api.publish(tenant.apiKey(), "key-1", "order.paid", Map.of("orderId", 2));
        Response differentType = api.publish(tenant.apiKey(), "key-1", "order.refunded", Map.of("orderId", 1));

        assertEquals(422, differentPayload.status());
        assertEquals("idempotency_key_reused", differentPayload.text("code"));
        assertEquals(422, differentType.status());
        assertEquals(1, count("SELECT count(*) FROM events"));
    }

    @Test
    void keyOrderInsideThePayloadDoesNotMatterForIdempotency() {
        TenantInfo tenant = api.createTenant("acme");
        Map<String, Object> ab = new LinkedHashMap<>();
        ab.put("a", 1);
        ab.put("b", Map.of("c", true));
        Map<String, Object> ba = new LinkedHashMap<>();
        ba.put("b", Map.of("c", true));
        ba.put("a", 1);

        UUID first = api.publishOk(tenant.apiKey(), "k", "order.paid", ab);
        Response retry = api.publish(tenant.apiKey(), "k", "order.paid", ba);

        assertEquals(202, retry.status());
        assertEquals(first.toString(), retry.text("eventId"));
    }

    @Test
    void idempotencyKeysArePerTenant() {
        TenantInfo acme = api.createTenant("acme");
        TenantInfo globex = api.createTenant("globex");

        UUID acmeEvent = api.publishOk(acme.apiKey(), "shared-key", "order.paid", Map.of("n", 1));
        UUID globexEvent = api.publishOk(globex.apiKey(), "shared-key", "order.paid", Map.of("n", 1));

        assertNotEquals(acmeEvent, globexEvent);
        assertEquals(2, count("SELECT count(*) FROM events"));
    }

    @Test
    void anEventWithNoSubscribedEndpointsIsStillStored() {
        TenantInfo tenant = api.createTenant("acme");
        api.createEndpoint(tenant.apiKey(), "http://localhost:9/users", List.of("user.signed_up"));

        Response response = api.publish(tenant.apiKey(), "k", "order.paid", Map.of("orderId", 1));

        assertEquals(202, response.status());
        assertEquals(0, response.body().get("deliveries").asInt());
        assertEquals(1, count("SELECT count(*) FROM events"));
    }

    @Test
    void requiresAnIdempotencyKey() {
        TenantInfo tenant = api.createTenant("acme");

        Response response = api.post("/events", tenant.apiKey(), Map.of("type", "order.paid", "payload", Map.of()));

        assertEquals(400, response.status());
        assertEquals("missing_idempotency_key", response.text("code"));
    }

    @Test
    void rejectsMissingAndInvalidApiKeys() {
        Response missing = api.publish(null, "k", "order.paid", Map.of());
        Response invalid = api.publish("whk_not-a-real-key", "k", "order.paid", Map.of());

        assertEquals(401, missing.status());
        assertEquals(401, invalid.status());
        assertEquals(0, count("SELECT count(*) FROM events"));
    }

    @Test
    void unauthenticatedRequestsGet401EvenWhenTheBodyIsInvalid() {
        Response response = api.post("/events", "whk_wrong", "{not json", Map.of("Idempotency-Key", "k"));

        assertEquals(401, response.status());
    }

    @Test
    void validatesTypeAndPayload() {
        TenantInfo tenant = api.createTenant("acme");

        Response badType = api.publish(tenant.apiKey(), "k1", "order paid!", Map.of());
        Response arrayPayload = api.publish(tenant.apiKey(), "k2", "order.paid", List.of(1, 2));
        Response malformed = api.post("/events", tenant.apiKey(), "{\"type\": ", Map.of("Idempotency-Key", "k3"));
        Map<String, Object> noPayload = new LinkedHashMap<>();
        noPayload.put("type", "order.paid");
        Response missingPayload = api.post("/events", tenant.apiKey(), noPayload, Map.of("Idempotency-Key", "k4"));

        assertEquals(400, badType.status());
        assertEquals("validation_failed", badType.text("code"));
        assertEquals(400, arrayPayload.status());
        assertEquals("invalid_payload", arrayPayload.text("code"));
        assertEquals(400, malformed.status());
        assertEquals(400, missingPayload.status());
        assertEquals("invalid_payload", missingPayload.text("code"));
        assertEquals(0, count("SELECT count(*) FROM events"));
    }

    @Test
    void rejectsPayloadsThatPostgresCannotStore() {
        TenantInfo tenant = api.createTenant("acme");

        Response response = api.publish(tenant.apiKey(), "k", "order.paid", Map.of("text", "a\u0000b"));

        assertEquals(400, response.status());
        assertEquals("invalid_payload", response.text("code"));
    }

    @Test
    void eventDetailsShowDeliveriesAndAreVisibleOnlyToTheirTenant() {
        TenantInfo acme = api.createTenant("acme");
        TenantInfo globex = api.createTenant("globex");
        api.createEndpoint(acme.apiKey(), "http://localhost:9/hook", List.of());
        UUID eventId = api.publishOk(acme.apiKey(), "k", "order.paid", Map.of("orderId", 99));

        Response own = api.get("/events/" + eventId, acme.apiKey());
        Response foreign = api.get("/events/" + eventId, globex.apiKey());

        assertEquals(200, own.status());
        assertEquals("order.paid", own.text("type"));
        assertEquals(99, own.body().get("payload").get("orderId").asInt());
        assertEquals(1, own.body().get("deliveries").size());
        assertEquals("PENDING", own.body().get("deliveries").get(0).get("status").asText());
        assertEquals(404, foreign.status());
    }
}
