package dev.khuzaima.webhooks.delivery;

import dev.khuzaima.webhooks.common.Rows;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/**
 * Creating delivery rows and reading them back. The queue mechanics (claiming and
 * recording results) live in {@link DeliveryQueue}.
 */
@Repository
public class DeliveryRepository {

    private static final String VIEW_COLUMNS = """
            d.id, d.event_id, d.endpoint_id, d.status, d.attempt_count,
            CASE WHEN d.status IN ('PENDING', 'IN_FLIGHT') THEN d.next_attempt_at END AS next_attempt_at,
            d.last_http_status, d.last_error, d.created_at, d.delivered_at, d.dead_at
            """;

    private final JdbcClient jdbc;

    public DeliveryRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * Creates one PENDING delivery per active endpoint of the tenant that subscribes
     * to this event type (an empty subscription list means "all types"). Must run in
     * the same transaction as the event insert: then the event and its deliveries are
     * saved together or not at all, so an accepted event can never be left without
     * its queue rows.
     *
     * @return the number of deliveries created
     */
    public int fanOut(UUID eventId, UUID tenantId, String eventType) {
        return jdbc.sql("""
                        INSERT INTO deliveries (id, event_id, endpoint_id)
                        SELECT gen_random_uuid(), :eventId, e.id
                        FROM endpoints e
                        WHERE e.tenant_id = :tenantId
                          AND e.status = 'ACTIVE'
                          AND (cardinality(e.event_types) = 0 OR :eventType = ANY (e.event_types))
                        """)
                .param("eventId", eventId)
                .param("tenantId", tenantId)
                .param("eventType", eventType)
                .update();
    }

    public int countForEvent(UUID eventId) {
        return jdbc.sql("SELECT count(*) FROM deliveries WHERE event_id = :eventId")
                .param("eventId", eventId)
                .query(Integer.class)
                .single();
    }

    public List<DeliveryView> findByEvent(UUID eventId) {
        return jdbc.sql("SELECT " + VIEW_COLUMNS + " FROM deliveries d WHERE d.event_id = :eventId ORDER BY d.created_at, d.id")
                .param("eventId", eventId)
                .query(DeliveryRepository::mapView)
                .list();
    }

    public Optional<DeliveryView> findById(UUID deliveryId) {
        return jdbc.sql("SELECT " + VIEW_COLUMNS + " FROM deliveries d WHERE d.id = :id")
                .param("id", deliveryId)
                .query(DeliveryRepository::mapView)
                .optional();
    }

    public record Attempt(int attemptNumber, String workerId, Integer httpStatus, Integer latencyMs, String error,
                          Instant attemptedAt) {
    }

    public List<Attempt> findAttempts(UUID deliveryId) {
        return jdbc.sql("""
                        SELECT attempt_number, worker_id, http_status, latency_ms, error, attempted_at
                        FROM delivery_attempts
                        WHERE delivery_id = :id
                        ORDER BY attempted_at, id
                        """)
                .param("id", deliveryId)
                .query((rs, rowNum) -> new Attempt(
                        rs.getInt("attempt_number"),
                        rs.getString("worker_id"),
                        Rows.integer(rs, "http_status"),
                        Rows.integer(rs, "latency_ms"),
                        rs.getString("error"),
                        Rows.instant(rs, "attempted_at")))
                .list();
    }

    public record DeadLetter(UUID deliveryId, UUID eventId, String eventType, UUID endpointId, String url,
                             int attempts, Integer lastHttpStatus, String lastError, Instant deadAt) {
    }

    /** Newest dead letters first, optionally for one endpoint. */
    public List<DeadLetter> findDeadLetters(UUID endpointId, int limit) {
        String filter = endpointId == null ? "" : "AND d.endpoint_id = :endpointId";
        JdbcClient.StatementSpec statement = jdbc.sql("""
                        SELECT d.id, d.event_id, ev.type, d.endpoint_id, ep.url, d.attempt_count,
                               d.last_http_status, d.last_error, d.dead_at
                        FROM deliveries d
                        JOIN events ev ON ev.id = d.event_id
                        JOIN endpoints ep ON ep.id = d.endpoint_id
                        WHERE d.status = 'DEAD' %s
                        ORDER BY d.dead_at DESC, d.id
                        LIMIT :limit
                        """.formatted(filter))
                .param("limit", limit);
        if (endpointId != null) {
            statement = statement.param("endpointId", endpointId);
        }
        return statement
                .query((rs, rowNum) -> new DeadLetter(
                        Rows.uuid(rs, "id"),
                        Rows.uuid(rs, "event_id"),
                        rs.getString("type"),
                        Rows.uuid(rs, "endpoint_id"),
                        rs.getString("url"),
                        rs.getInt("attempt_count"),
                        Rows.integer(rs, "last_http_status"),
                        rs.getString("last_error"),
                        Rows.instant(rs, "dead_at")))
                .list();
    }

    public enum ReplayOutcome { REPLAYED, NOT_FOUND, NOT_REPLAYABLE }

    /**
     * Puts a finished delivery (DEAD, or DELIVERED for a deliberate re-send) back in
     * the queue with a fresh attempt budget. The attempt log is kept.
     */
    public ReplayOutcome replay(UUID deliveryId) {
        int updated = jdbc.sql("""
                        UPDATE deliveries
                        SET status = 'PENDING', attempt_count = 0, next_attempt_at = now(),
                            dead_at = NULL, delivered_at = NULL, last_error = NULL, last_http_status = NULL,
                            updated_at = now()
                        WHERE id = :id AND status IN ('DEAD', 'DELIVERED')
                        """)
                .param("id", deliveryId)
                .update();
        if (updated == 1) {
            return ReplayOutcome.REPLAYED;
        }
        return findById(deliveryId).isPresent() ? ReplayOutcome.NOT_REPLAYABLE : ReplayOutcome.NOT_FOUND;
    }

    /** Replays up to {@code limit} dead letters, oldest first, optionally for one endpoint. */
    public int replayDeadLetters(UUID endpointId, int limit) {
        String filter = endpointId == null ? "" : "AND endpoint_id = :endpointId";
        JdbcClient.StatementSpec statement = jdbc.sql("""
                        WITH targets AS (
                            SELECT id FROM deliveries
                            WHERE status = 'DEAD' %s
                            ORDER BY dead_at
                            LIMIT :limit
                            FOR UPDATE SKIP LOCKED
                        )
                        UPDATE deliveries d
                        SET status = 'PENDING', attempt_count = 0, next_attempt_at = now(),
                            dead_at = NULL, last_error = NULL, last_http_status = NULL, updated_at = now()
                        FROM targets t
                        WHERE d.id = t.id
                        """.formatted(filter))
                .param("limit", limit);
        if (endpointId != null) {
            statement = statement.param("endpointId", endpointId);
        }
        return statement.update();
    }

    /** Delivery counts per status (every status present, zero if none), optionally for one endpoint. */
    public Map<String, Long> countByStatus(UUID endpointId) {
        Map<String, Long> counts = new LinkedHashMap<>();
        for (String status : List.of("PENDING", "IN_FLIGHT", "DELIVERED", "DEAD")) {
            counts.put(status, 0L);
        }
        String filter = endpointId == null ? "" : " WHERE endpoint_id = :endpointId";
        JdbcClient.StatementSpec statement = jdbc.sql("SELECT status, count(*) AS n FROM deliveries" + filter + " GROUP BY status");
        if (endpointId != null) {
            statement = statement.param("endpointId", endpointId);
        }
        statement.query((rs, rowNum) -> Map.entry(rs.getString("status"), rs.getLong("n")))
                .list()
                .forEach(entry -> counts.put(entry.getKey(), entry.getValue()));
        return counts;
    }

    static DeliveryView mapView(ResultSet rs, int rowNum) throws SQLException {
        return new DeliveryView(
                Rows.uuid(rs, "id"),
                Rows.uuid(rs, "event_id"),
                Rows.uuid(rs, "endpoint_id"),
                rs.getString("status"),
                rs.getInt("attempt_count"),
                Rows.instant(rs, "next_attempt_at"),
                Rows.integer(rs, "last_http_status"),
                rs.getString("last_error"),
                Rows.instant(rs, "created_at"),
                Rows.instant(rs, "delivered_at"),
                Rows.instant(rs, "dead_at"));
    }
}
