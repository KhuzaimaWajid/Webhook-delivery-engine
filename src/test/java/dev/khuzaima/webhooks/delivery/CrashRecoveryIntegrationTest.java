package dev.khuzaima.webhooks.delivery;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.khuzaima.webhooks.IntegrationTestBase;
import dev.khuzaima.webhooks.support.TestApi.TenantInfo;
import dev.khuzaima.webhooks.support.TestReceiver;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * A "crashed" worker is simulated by claiming rows and never reporting back, which
 * is exactly what the database sees when a process is killed. Lease is 3s here.
 */
class CrashRecoveryIntegrationTest extends IntegrationTestBase {

    private TestReceiver receiver;
    private UUID eventId;

    @BeforeEach
    void setUp() {
        receiver = TestReceiver.start();
        TenantInfo tenant = api.createTenant("acme");
        api.createEndpoint(tenant.apiKey(), receiver.url("/hook"), List.of());
        eventId = api.publishOk(tenant.apiKey(), "k1", "order.paid", Map.of("orderId", 1));
    }

    @AfterEach
    void stopReceiver() {
        receiver.close();
    }

    private void runUntilSomethingIsClaimed(DeliveryWorker worker) {
        await().atMost(Duration.ofSeconds(10)).pollInterval(Duration.ofMillis(100)).until(() -> worker.runOnce() > 0);
    }

    @Test
    void aDeliveryHeldByADeadWorkerIsSentByAnotherOnceTheLeaseExpires() {
        queue.claim("crashed-worker", 10);
        DeliveryWorker survivor = newWorker("worker-1");
        assertEquals(0, survivor.runOnce(), "the lease still protects the row");

        runUntilSomethingIsClaimed(survivor);

        assertEquals("DELIVERED", deliveryStatus(eventId));
        assertEquals(1, receiver.requests().size());
        List<String> history = jdbc.sql("""
                        SELECT attempt_number || ' ' || worker_id || ' ' || coalesce(http_status::text, error)
                        FROM delivery_attempts ORDER BY attempt_number
                        """)
                .query(String.class).list();
        assertEquals(List.of(
                "1 crashed-worker " + DeliveryQueue.LEASE_EXPIRED_ERROR,
                "2 worker-1 200"), history);
    }

    @Test
    void aWorkerThatWakesUpAfterItsLeaseExpiredCannotOverwriteTheResult() {
        ClaimedDelivery stale = queue.claim("stalled-worker", 10).get(0);
        runUntilSomethingIsClaimed(newWorker("worker-1"));
        assertEquals("DELIVERED", deliveryStatus(eventId));

        boolean staleSuccessCounted = queue.recordSuccess(stale, "stalled-worker", SendResult.delivered(200, 5));
        boolean staleFailureCounted = queue.recordFailure(stale, "stalled-worker",
                SendResult.failed(500, 5, "HTTP 500", null), Duration.ofSeconds(1)).isPresent();

        assertFalse(staleSuccessCounted);
        assertFalse(staleFailureCounted);
        assertEquals("DELIVERED", deliveryStatus(eventId), "the fencing token protected the real outcome");
        assertEquals(2, count("SELECT count(*) FROM delivery_attempts WHERE worker_id = 'stalled-worker' AND http_status IS NOT NULL"),
                "stale attempts are still logged, because they really happened");
    }

    @Test
    void ifTheLastAllowedAttemptDiedWithItsWorkerTheDeliveryIsDeadLetteredWithoutAnotherSend() {
        jdbc.sql("UPDATE deliveries SET attempt_count = 2").update();
        assertEquals(3, queue.claim("crashed-worker", 10).get(0).attempt(), "the final allowed attempt");

        runUntilSomethingIsClaimed(newWorker("worker-1"));

        assertEquals("DEAD", deliveryStatus(eventId));
        assertEquals(0, receiver.requests().size(), "a crash loop cannot turn into endless sends");
        assertTrue(jdbc.sql("SELECT last_error FROM deliveries").query(String.class).single().startsWith("not sent again"));
    }
}
