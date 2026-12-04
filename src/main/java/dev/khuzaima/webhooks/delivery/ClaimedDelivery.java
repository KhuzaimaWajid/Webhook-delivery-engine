package dev.khuzaima.webhooks.delivery;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * A delivery this worker has leased and must now send.
 *
 * @param attempt        attempt number, counted at claim time (1 = first try)
 * @param leaseToken     fencing token; results are only recorded while the row still has it
 * @param recovered      true if the previous worker's lease expired without a result
 * @param signingSecrets the current secret, plus the previous one during a rotation
 */
public record ClaimedDelivery(
        UUID deliveryId,
        int attempt,
        UUID leaseToken,
        boolean recovered,
        UUID eventId,
        String eventType,
        String payloadJson,
        Instant eventCreatedAt,
        UUID endpointId,
        String url,
        List<String> signingSecrets) {
}
