package dev.khuzaima.webhooks.delivery;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.khuzaima.webhooks.IntegrationTestBase;
import dev.khuzaima.webhooks.support.TestApi.EndpointInfo;
import dev.khuzaima.webhooks.support.TestApi.TenantInfo;
import dev.khuzaima.webhooks.support.TestReceiver;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Test profile: the circuit opens after 3 failures in a row, cooldown 1s doubling up to 2s. */
class CircuitBreakerIntegrationTest extends IntegrationTestBase {

    private TestReceiver receiver;
    private TenantInfo tenant;

    @BeforeEach
    void setUp() {
        receiver = TestReceiver.start();
        tenant = api.createTenant("acme");
    }

    @AfterEach
    void stopReceiver() {
        receiver.close();
    }

    private String circuit(UUID endpointId) {
        return api.get("/endpoints/" + endpointId, tenant.apiKey()).text("circuit");
    }

    /** Puts the endpoint straight into HALF_OPEN: tripped, with the cooldown already over. */
    private void makeHalfOpen(UUID endpointId) {
        jdbc.sql("UPDATE endpoints SET consecutive_failures = 3, paused_until = now() - interval '1 second' WHERE id = ?")
                .param(endpointId)
                .update();
    }

    @Test
    void repeatedFailuresOpenTheCircuitAndStopTrafficToThatEndpointOnly() throws Exception {
        receiver.respondWith((request, call) -> request.path().equals("/down") ? 500 : 200);
        EndpointInfo broken = api.createEndpoint(tenant.apiKey(), receiver.url("/down"), List.of());
        EndpointInfo healthy = api.createEndpoint(tenant.apiKey(), receiver.url("/up"), List.of());
        for (int i = 0; i < 10; i++) {
            api.publishOk(tenant.apiKey(), "event-" + i, "order.paid", Map.of("n", i));
        }
        DeliveryWorker worker = newWorker("worker-1");

        worker.runOnce();

        assertEquals("OPEN", circuit(broken.id()));
        assertEquals("CLOSED", circuit(healthy.id()));
        assertEquals(10, count("SELECT count(*) FROM deliveries WHERE status = 'DELIVERED' AND endpoint_id = ?", healthy.id()),
                "the healthy endpoint is not slowed down");
        int requestsWhenOpened = receiver.requestsTo("/down").size();
        for (int i = 0; i < 10; i++) {
            worker.runOnce();
            Thread.sleep(30);
        }
        assertEquals(requestsWhenOpened, receiver.requestsTo("/down").size(), "no traffic while the circuit is open");
        assertEquals(10, count("SELECT count(*) FROM deliveries WHERE status = 'PENDING' AND endpoint_id = ?", broken.id()),
                "paused deliveries wait; they are not dead-lettered");
    }

    @Test
    void halfOpenLetsExactlyOneTestDeliveryThrough() {
        UUID endpoint = api.createEndpoint(tenant.apiKey(), receiver.url("/hook"), List.of()).id();
        seedDeliveries(tenant.id(), endpoint, 5, "e");
        makeHalfOpen(endpoint);

        List<ClaimedDelivery> first = queue.claim("worker-1", 50);
        List<ClaimedDelivery> second = queue.claim("worker-2", 50);

        assertEquals(1, first.size(), "one probe");
        assertEquals(0, second.size(), "no second probe while the first is in flight");
        assertEquals("OPEN", circuit(endpoint), "the probe holds the circuit until its result is in");
    }

    @Test
    void aSuccessfulProbeClosesTheCircuitAndTheBacklogDrains() {
        UUID endpoint = api.createEndpoint(tenant.apiKey(), receiver.url("/hook"), List.of()).id();
        seedDeliveries(tenant.id(), endpoint, 5, "e");
        makeHalfOpen(endpoint);
        DeliveryWorker worker = newWorker("worker-1");

        assertEquals(1, worker.runOnce(), "the probe");
        assertEquals("CLOSED", circuit(endpoint));
        assertEquals(4, worker.runOnce(), "the rest flows normally again");
        assertEquals(5, count("SELECT count(*) FROM deliveries WHERE status = 'DELIVERED'"));
        assertEquals(0, count("SELECT consecutive_failures FROM endpoints"));
    }

    @Test
    void aFailedProbeReopensTheCircuitWithALongerCooldown() {
        receiver.respondWith((request, call) -> 503);
        UUID endpoint = api.createEndpoint(tenant.apiKey(), receiver.url("/hook"), List.of()).id();
        seedDeliveries(tenant.id(), endpoint, 2, "e");
        makeHalfOpen(endpoint);

        assertEquals(1, newWorker("worker-1").runOnce());

        assertEquals("OPEN", circuit(endpoint));
        assertEquals(4, count("SELECT consecutive_failures FROM endpoints"));
        long pausedForMillis = count("SELECT (extract(epoch FROM paused_until - now()) * 1000)::bigint FROM endpoints");
        assertTrue(pausedForMillis > 1000 && pausedForMillis <= 2000,
                "cooldown doubled from 1s to the 2s cap (a 1s cooldown would leave less than 1000 ms), was "
                        + pausedForMillis + " ms");
        assertEquals(1, receiver.requests().size());
    }
}
