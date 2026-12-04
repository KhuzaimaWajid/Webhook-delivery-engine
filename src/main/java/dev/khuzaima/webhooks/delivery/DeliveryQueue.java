package dev.khuzaima.webhooks.delivery;

import dev.khuzaima.webhooks.common.Rows;
import dev.khuzaima.webhooks.config.AppProperties;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/**
 * PostgreSQL as a work queue. Every method is a single SQL statement, so each one
 * is atomic on its own and costs one round trip.
 *
 * Claiming: a worker takes a batch of due rows with FOR UPDATE SKIP LOCKED, marks
 * them IN_FLIGHT with a lease and commits before sending anything. Other workers
 * skip rows that are locked instead of waiting, so many workers never block each
 * other and never hold the same row at the same time.
 *
 * Crash recovery: claiming sets next_attempt_at to the end of the lease. If the
 * worker dies, the row simply becomes due again when the lease runs out and the
 * next claimer records a "lease expired" attempt for the lost one.
 *
 * Fencing: claiming writes a new random lease_token. Results are recorded only if
 * the token still matches, so a worker that stalled past its lease can never
 * overwrite the outcome of the worker that took over.
 */
@Repository
public class DeliveryQueue {

    static final String LEASE_EXPIRED_ERROR =
            "lease expired before a result was recorded (worker crashed or stalled)";

    /** Shared end of both claim statements: take the picked rows, lease them, return what is needed to send. */
    private static final String LEASE_PICKED_ROWS = """
            claimed AS (
                UPDATE deliveries d
                SET status = 'IN_FLIGHT',
                    attempt_count = d.attempt_count + 1,
                    locked_by = :workerId,
                    lease_token = gen_random_uuid(),
                    locked_until = now() + make_interval(secs => :leaseSeconds),
                    next_attempt_at = now() + make_interval(secs => :leaseSeconds),
                    updated_at = now()
                FROM picked p
                WHERE d.id = p.id
                RETURNING d.id, d.event_id, d.endpoint_id, d.attempt_count, d.lease_token,
                          p.previous_status, p.previous_worker
            ),
            recovered AS (
                INSERT INTO delivery_attempts (delivery_id, attempt_number, worker_id, error)
                SELECT c.id, c.attempt_count - 1, c.previous_worker, :leaseExpiredError
                FROM claimed c
                WHERE c.previous_status = 'IN_FLIGHT'
            )
            SELECT c.id AS delivery_id, c.attempt_count, c.lease_token,
                   c.previous_status = 'IN_FLIGHT' AS recovered,
                   ev.id AS event_id, ev.type AS event_type, CAST(ev.payload AS text) AS payload,
                   ev.created_at AS event_created_at,
                   ep.id AS endpoint_id, ep.url, ep.secret,
                   CASE WHEN ep.previous_secret_expires_at > now() THEN ep.previous_secret END AS previous_secret
            FROM claimed c
            JOIN events ev ON ev.id = c.event_id
            JOIN endpoints ep ON ep.id = c.endpoint_id
            """;

    /**
     * Normal claim, for endpoints whose circuit is closed. Endpoints are visited in
     * random order and each gives at most {@code perEndpoint} of its oldest due rows,
     * limited further by how many it already has in flight. So one tenant with a huge
     * backlog cannot fill every batch, and one slow endpoint cannot hold every
     * worker. Rows are locked only as the batch fills (no over-locking), and paused
     * endpoints are never scanned.
     */
    private static final String CLAIM_SQL = """
            WITH picked AS (
                SELECT d.id, d.status AS previous_status, d.locked_by AS previous_worker
                FROM (
                    SELECT e.id
                    FROM endpoints e
                    WHERE e.status = 'ACTIVE'
                      AND e.consecutive_failures < :threshold
                      AND (e.paused_until IS NULL OR e.paused_until <= now())
                    ORDER BY random()
                ) ep
                CROSS JOIN LATERAL (
                    SELECT count(*) AS in_flight
                    FROM deliveries f
                    WHERE f.endpoint_id = ep.id
                      AND f.status = 'IN_FLIGHT'
                      AND f.locked_until > now()
                ) load
                CROSS JOIN LATERAL (
                    SELECT d.id, d.status, d.locked_by
                    FROM deliveries d
                    WHERE d.endpoint_id = ep.id
                      AND d.status IN ('PENDING', 'IN_FLIGHT')
                      AND d.next_attempt_at <= now()
                    ORDER BY d.next_attempt_at
                    LIMIT GREATEST(LEAST(:perEndpoint, :maxInFlight - load.in_flight), 0)
                    FOR UPDATE SKIP LOCKED
                ) d
                LIMIT :batchSize
            ),
            """ + LEASE_PICKED_ROWS;

    /**
     * Half-open circuit: the cooldown of a tripped endpoint is over. Exactly one
     * delivery goes out as a test. The endpoint row is locked (SKIP LOCKED) and its
     * paused_until is pushed out by one lease, so no other worker sends a second
     * test meanwhile. If this worker dies, the lease ends and a new test is allowed.
     */
    private static final String PROBE_SQL = """
            WITH probe AS (
                SELECT e.id
                FROM endpoints e
                WHERE e.status = 'ACTIVE'
                  AND e.consecutive_failures >= :threshold
                  AND (e.paused_until IS NULL OR e.paused_until <= now())
                  AND EXISTS (
                      SELECT 1 FROM deliveries d
                      WHERE d.endpoint_id = e.id
                        AND d.status IN ('PENDING', 'IN_FLIGHT')
                        AND d.next_attempt_at <= now())
                LIMIT :maxProbes
                FOR UPDATE SKIP LOCKED
            ),
            reserved AS (
                UPDATE endpoints e
                SET paused_until = now() + make_interval(secs => :leaseSeconds),
                    updated_at = now()
                FROM probe p
                WHERE e.id = p.id
                RETURNING e.id
            ),
            picked AS (
                SELECT d.id, d.status AS previous_status, d.locked_by AS previous_worker
                FROM reserved r
                CROSS JOIN LATERAL (
                    SELECT d.id, d.status, d.locked_by
                    FROM deliveries d
                    WHERE d.endpoint_id = r.id
                      AND d.status IN ('PENDING', 'IN_FLIGHT')
                      AND d.next_attempt_at <= now()
                    ORDER BY d.next_attempt_at
                    LIMIT 1
                    FOR UPDATE SKIP LOCKED
                ) d
            ),
            """ + LEASE_PICKED_ROWS;

    /** Success: mark delivered (if we still hold the lease), log the attempt, close the circuit. */
    private static final String SUCCESS_SQL = """
            WITH done AS (
                UPDATE deliveries
                SET status = 'DELIVERED', delivered_at = now(), updated_at = now(),
                    locked_by = NULL, locked_until = NULL, lease_token = NULL,
                    last_http_status = :httpStatus, last_error = NULL
                WHERE id = :id AND lease_token = :leaseToken
                RETURNING id
            ),
            attempt AS (
                INSERT INTO delivery_attempts (delivery_id, attempt_number, worker_id, http_status, latency_ms)
                VALUES (:id, :attempt, :workerId, :httpStatus, :latencyMs)
            ),
            health AS (
                UPDATE endpoints
                SET consecutive_failures = 0, paused_until = NULL, updated_at = now()
                WHERE id = :endpointId AND (consecutive_failures > 0 OR paused_until IS NOT NULL)
            )
            SELECT count(*) FROM done
            """;

    /**
     * Failure: schedule a retry, or dead-letter when attempts are used up; log the
     * attempt; count the failure against the endpoint and open its circuit once the
     * threshold is reached. Each extra failure doubles the cooldown, up to the max.
     * The attempt log and endpoint health are updated even if the lease was lost,
     * because they describe what really happened.
     */
    private static final String FAILURE_SQL = """
            WITH failed AS (
                UPDATE deliveries
                SET status = CASE WHEN attempt_count >= :maxAttempts THEN 'DEAD' ELSE 'PENDING' END,
                    next_attempt_at = CASE WHEN attempt_count >= :maxAttempts THEN next_attempt_at
                                           ELSE now() + make_interval(secs => :delaySeconds) END,
                    dead_at = CASE WHEN attempt_count >= :maxAttempts THEN now() END,
                    locked_by = NULL, locked_until = NULL, lease_token = NULL,
                    last_http_status = :httpStatus, last_error = :error, updated_at = now()
                WHERE id = :id AND lease_token = :leaseToken
                RETURNING status
            ),
            attempt AS (
                INSERT INTO delivery_attempts (delivery_id, attempt_number, worker_id, http_status, latency_ms, error)
                VALUES (:id, :attempt, :workerId, :httpStatus, :latencyMs, :error)
            ),
            health AS (
                UPDATE endpoints
                SET consecutive_failures = consecutive_failures + 1,
                    paused_until = CASE
                        WHEN consecutive_failures + 1 >= :threshold
                        THEN now() + make_interval(secs => LEAST(
                                :cooldownSeconds * power(2, LEAST(consecutive_failures + 1 - :threshold, 20)),
                                :maxCooldownSeconds))
                        ELSE paused_until END,
                    updated_at = now()
                WHERE id = :endpointId
            )
            SELECT status FROM failed
            """;

    /** A row recovered from a crashed worker with no attempts left: dead-letter it without sending. */
    private static final String DEAD_UNSENT_SQL = """
            WITH dead AS (
                UPDATE deliveries
                SET status = 'DEAD', dead_at = now(), updated_at = now(),
                    locked_by = NULL, locked_until = NULL, lease_token = NULL, last_error = :error
                WHERE id = :id AND lease_token = :leaseToken
                RETURNING id
            )
            INSERT INTO delivery_attempts (delivery_id, attempt_number, worker_id, error)
            SELECT id, :attempt, :workerId, :error FROM dead
            """;

    private final JdbcClient jdbc;
    private final int threshold;
    private final int perEndpoint;
    private final int maxInFlight;
    private final int maxAttempts;
    private final double leaseSeconds;
    private final double cooldownSeconds;
    private final double maxCooldownSeconds;

    public DeliveryQueue(JdbcClient jdbc, AppProperties properties) {
        this.jdbc = jdbc;
        this.threshold = properties.circuitBreaker().failureThreshold();
        this.perEndpoint = properties.delivery().perEndpointBatch();
        this.maxInFlight = properties.delivery().maxInFlightPerEndpoint();
        this.maxAttempts = properties.delivery().maxAttempts();
        this.leaseSeconds = seconds(properties.worker().lease());
        this.cooldownSeconds = seconds(properties.circuitBreaker().cooldown());
        this.maxCooldownSeconds = seconds(properties.circuitBreaker().maxCooldown());
    }

    /** Leases up to {@code max} deliveries: half-open circuit tests first, then normal work. */
    public List<ClaimedDelivery> claim(String workerId, int max) {
        List<ClaimedDelivery> claimed = new ArrayList<>(claimProbes(workerId, max));
        int remaining = max - claimed.size();
        if (remaining > 0) {
            claimed.addAll(claimBatch(workerId, remaining));
        }
        return claimed;
    }

    List<ClaimedDelivery> claimBatch(String workerId, int batchSize) {
        return jdbc.sql(CLAIM_SQL)
                .param("threshold", threshold)
                .param("perEndpoint", perEndpoint)
                .param("maxInFlight", maxInFlight)
                .param("batchSize", batchSize)
                .param("workerId", workerId)
                .param("leaseSeconds", leaseSeconds)
                .param("leaseExpiredError", LEASE_EXPIRED_ERROR)
                .query(DeliveryQueue::mapClaimed)
                .list();
    }

    List<ClaimedDelivery> claimProbes(String workerId, int maxProbes) {
        return jdbc.sql(PROBE_SQL)
                .param("threshold", threshold)
                .param("maxProbes", maxProbes)
                .param("workerId", workerId)
                .param("leaseSeconds", leaseSeconds)
                .param("leaseExpiredError", LEASE_EXPIRED_ERROR)
                .query(DeliveryQueue::mapClaimed)
                .list();
    }

    /** @return false if the lease was lost (another worker took over); the attempt is still logged */
    public boolean recordSuccess(ClaimedDelivery delivery, String workerId, SendResult result) {
        return jdbc.sql(SUCCESS_SQL)
                .param("id", delivery.deliveryId())
                .param("leaseToken", delivery.leaseToken())
                .param("attempt", delivery.attempt())
                .param("workerId", workerId)
                .param("httpStatus", result.httpStatus())
                .param("latencyMs", (int) Math.min(Integer.MAX_VALUE, result.latencyMs()))
                .param("endpointId", delivery.endpointId())
                .query(Long.class)
                .single() == 1L;
    }

    /** @return the new status (PENDING or DEAD), or empty if the lease was lost */
    public Optional<String> recordFailure(ClaimedDelivery delivery, String workerId, SendResult result, Duration retryDelay) {
        return jdbc.sql(FAILURE_SQL)
                .param("id", delivery.deliveryId())
                .param("leaseToken", delivery.leaseToken())
                .param("maxAttempts", maxAttempts)
                .param("delaySeconds", seconds(retryDelay))
                .param("attempt", delivery.attempt())
                .param("workerId", workerId)
                .param("httpStatus", result.httpStatus())
                .param("latencyMs", (int) Math.min(Integer.MAX_VALUE, result.latencyMs()))
                .param("error", result.error())
                .param("endpointId", delivery.endpointId())
                .param("threshold", threshold)
                .param("cooldownSeconds", cooldownSeconds)
                .param("maxCooldownSeconds", maxCooldownSeconds)
                .query(String.class)
                .optional();
    }

    /** @return false if the lease was lost */
    public boolean deadLetterUnsent(ClaimedDelivery delivery, String workerId, String reason) {
        return jdbc.sql(DEAD_UNSENT_SQL)
                .param("id", delivery.deliveryId())
                .param("leaseToken", delivery.leaseToken())
                .param("attempt", delivery.attempt())
                .param("workerId", workerId)
                .param("error", reason)
                .update() == 1;
    }

    private static ClaimedDelivery mapClaimed(ResultSet rs, int rowNum) throws SQLException {
        String secret = rs.getString("secret");
        String previousSecret = rs.getString("previous_secret");
        List<String> secrets = previousSecret == null ? List.of(secret) : List.of(secret, previousSecret);
        return new ClaimedDelivery(
                Rows.uuid(rs, "delivery_id"),
                rs.getInt("attempt_count"),
                Rows.uuid(rs, "lease_token"),
                rs.getBoolean("recovered"),
                Rows.uuid(rs, "event_id"),
                rs.getString("event_type"),
                rs.getString("payload"),
                Rows.instant(rs, "event_created_at"),
                Rows.uuid(rs, "endpoint_id"),
                rs.getString("url"),
                secrets);
    }

    private static double seconds(Duration duration) {
        return duration.toMillis() / 1000.0;
    }
}
