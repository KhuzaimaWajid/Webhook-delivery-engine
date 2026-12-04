package dev.khuzaima.webhooks.delivery;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.khuzaima.webhooks.IntegrationTestBase;
import dev.khuzaima.webhooks.support.TestApi.TenantInfo;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** The queue itself: SKIP LOCKED claiming, fairness and the per-endpoint cap, without HTTP. */
class DeliveryClaimIntegrationTest extends IntegrationTestBase {

    private UUID endpoint(TenantInfo tenant, String path) {
        return api.createEndpoint(tenant.apiKey(), "http://localhost:9" + path, List.of()).id();
    }

    @Test
    void concurrentClaimersNeverHoldTheSameRow() throws Exception {
        TenantInfo tenant = api.createTenant("acme");
        for (String path : List.of("/a", "/b", "/c")) {
            seedDeliveries(tenant.id(), endpoint(tenant, path), 400, path);
        }
        Set<UUID> claimed = ConcurrentHashMap.newKeySet();
        AtomicInteger claimedTwice = new AtomicInteger();
        List<Future<?>> claimers = new ArrayList<>();

        try (ExecutorService pool = Executors.newFixedThreadPool(8)) {
            for (int i = 0; i < 8; i++) {
                String workerId = "claimer-" + i;
                claimers.add(pool.submit(() -> {
                    while (count("SELECT count(*) FROM deliveries WHERE status <> 'DELIVERED'") > 0) {
                        for (ClaimedDelivery delivery : queue.claim(workerId, 25)) {
                            if (!claimed.add(delivery.deliveryId())) {
                                claimedTwice.incrementAndGet();
                            }
                            assertTrue(queue.recordSuccess(delivery, workerId, SendResult.delivered(200, 1)));
                        }
                    }
                    return null;
                }));
            }
            for (Future<?> claimer : claimers) {
                claimer.get();
            }
        }

        assertEquals(0, claimedTwice.get(), "a row was claimed by two workers at once");
        assertEquals(1200, claimed.size());
        assertEquals(1200, count("SELECT count(*) FROM deliveries WHERE status = 'DELIVERED'"));
    }

    @Test
    void aBigBacklogOnOneEndpointDoesNotStarveAnother() {
        TenantInfo tenant = api.createTenant("acme");
        UUID busy = endpoint(tenant, "/busy");
        UUID quiet = endpoint(tenant, "/quiet");
        seedDeliveries(tenant.id(), busy, 200, "busy");
        seedDeliveries(tenant.id(), quiet, 3, "quiet");

        List<ClaimedDelivery> batch = queue.claim("worker-1", 50);

        assertEquals(3, batch.stream().filter(d -> d.endpointId().equals(quiet)).count(),
                "the quiet endpoint's newer rows are in the very first batch");
        assertEquals(20, batch.stream().filter(d -> d.endpointId().equals(busy)).count(),
                "the busy endpoint gives at most per-endpoint-batch rows");
    }

    @Test
    void oneEndpointNeverHasMoreThanTheCapInFlight() {
        TenantInfo tenant = api.createTenant("acme");
        seedDeliveries(tenant.id(), endpoint(tenant, "/slow"), 300, "slow");

        int total = 0;
        for (int i = 0; i < 10; i++) {
            total += queue.claim("worker-" + i, 50).size();
        }

        assertEquals(100, total, "max-in-flight-per-endpoint is 100 in the test profile");
        assertEquals(100, count("SELECT count(*) FROM deliveries WHERE status = 'IN_FLIGHT'"));
    }

    @Test
    void claimingLeasesTheRowWithAFreshTokenAndCountsTheAttempt() {
        TenantInfo tenant = api.createTenant("acme");
        seedDeliveries(tenant.id(), endpoint(tenant, "/a"), 1, "a");

        ClaimedDelivery delivery = queue.claim("worker-1", 10).get(0);

        assertEquals(1, delivery.attempt());
        assertFalse(delivery.recovered());
        assertEquals(1, count("""
                SELECT count(*) FROM deliveries
                WHERE status = 'IN_FLIGHT' AND locked_by = 'worker-1' AND lease_token = ?
                  AND locked_until > now() AND next_attempt_at = locked_until AND attempt_count = 1
                """, delivery.leaseToken()));
        assertEquals(0, queue.claim("worker-2", 10).size(), "a leased row is invisible to other workers");
    }
}
