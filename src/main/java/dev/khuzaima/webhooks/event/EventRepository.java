package dev.khuzaima.webhooks.event;

import dev.khuzaima.webhooks.common.Rows;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class EventRepository {

    private final JdbcClient jdbc;

    public EventRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /** The event that already owns an idempotency key, and whether the new request matches it. */
    public record ExistingEvent(UUID id, boolean sameType, boolean samePayload) {
    }

    public record StoredEvent(UUID id, String type, String payloadJson, Instant createdAt) {
    }

    /**
     * Inserts the event unless the tenant already used this idempotency key.
     * If another transaction is inserting the same key right now, PostgreSQL waits
     * for it to finish, so two concurrent retries can never both succeed.
     *
     * @return true if inserted, false if the key was already taken
     */
    public boolean insertIfAbsent(UUID id, UUID tenantId, String type, String payloadJson, String idempotencyKey) {
        return jdbc.sql("""
                        INSERT INTO events (id, tenant_id, type, payload, idempotency_key)
                        VALUES (:id, :tenantId, :type, CAST(:payload AS jsonb), :idempotencyKey)
                        ON CONFLICT (tenant_id, idempotency_key) DO NOTHING
                        """)
                .param("id", id)
                .param("tenantId", tenantId)
                .param("type", type)
                .param("payload", payloadJson)
                .param("idempotencyKey", idempotencyKey)
                .update() == 1;
    }

    /** jsonb equality ignores key order and whitespace, so {"a":1,"b":2} equals {"b":2,"a":1}. */
    public Optional<ExistingEvent> findByIdempotencyKey(UUID tenantId, String idempotencyKey, String type, String payloadJson) {
        return jdbc.sql("""
                        SELECT id, type = :type AS same_type, payload = CAST(:payload AS jsonb) AS same_payload
                        FROM events
                        WHERE tenant_id = :tenantId AND idempotency_key = :idempotencyKey
                        """)
                .param("type", type)
                .param("payload", payloadJson)
                .param("tenantId", tenantId)
                .param("idempotencyKey", idempotencyKey)
                .query((rs, rowNum) -> new ExistingEvent(
                        Rows.uuid(rs, "id"), rs.getBoolean("same_type"), rs.getBoolean("same_payload")))
                .optional();
    }

    public Optional<StoredEvent> findById(UUID tenantId, UUID id) {
        return jdbc.sql("""
                        SELECT id, type, CAST(payload AS text) AS payload, created_at
                        FROM events
                        WHERE tenant_id = :tenantId AND id = :id
                        """)
                .param("tenantId", tenantId)
                .param("id", id)
                .query((rs, rowNum) -> new StoredEvent(
                        Rows.uuid(rs, "id"), rs.getString("type"), rs.getString("payload"),
                        Rows.instant(rs, "created_at")))
                .optional();
    }
}
