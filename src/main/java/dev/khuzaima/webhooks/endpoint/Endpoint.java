package dev.khuzaima.webhooks.endpoint;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * A customer URL and its delivery state, as shown by the API. Never includes the
 * signing secret: secrets are returned only when created or rotated.
 *
 * @param circuit CLOSED (normal), OPEN (paused after repeated failures) or
 *                HALF_OPEN (cooldown over; the next delivery is a single test)
 */
public record Endpoint(
        UUID id,
        String url,
        List<String> eventTypes,
        String status,
        String circuit,
        int consecutiveFailures,
        Instant pausedUntil,
        Instant previousSecretExpiresAt,
        Instant createdAt) {
}
