package dev.khuzaima.webhooks.tenant;

import java.time.Instant;
import java.util.UUID;

/** A customer that sends events. */
public record Tenant(UUID id, String name, Instant createdAt) {
}
