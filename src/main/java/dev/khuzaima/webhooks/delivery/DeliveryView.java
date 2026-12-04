package dev.khuzaima.webhooks.delivery;

import java.time.Instant;
import java.util.UUID;

/** Read model of one delivery (one event going to one endpoint). */
public record DeliveryView(
        UUID id,
        UUID eventId,
        UUID endpointId,
        String status,
        int attempts,
        Instant nextAttemptAt,
        Integer lastHttpStatus,
        String lastError,
        Instant createdAt,
        Instant deliveredAt,
        Instant deadAt) {
}
