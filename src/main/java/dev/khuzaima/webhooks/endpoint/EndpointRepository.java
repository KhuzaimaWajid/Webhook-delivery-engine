package dev.khuzaima.webhooks.endpoint;

import dev.khuzaima.webhooks.common.Rows;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class EndpointRepository {

    /**
     * Columns for {@link Endpoint}. The circuit state is computed with the database
     * clock so every worker and API node agrees on it. Event types are joined with
     * commas; they are validated to never contain one.
     */
    private static final String COLUMNS = """
            id, url, array_to_string(event_types, ',') AS event_types, status,
            CASE WHEN consecutive_failures < :threshold THEN 'CLOSED'
                 WHEN paused_until > now() THEN 'OPEN'
                 ELSE 'HALF_OPEN' END AS circuit,
            consecutive_failures, paused_until,
            CASE WHEN previous_secret_expires_at > now() THEN previous_secret_expires_at END
                AS previous_secret_expires_at,
            created_at
            """;

    private final JdbcClient jdbc;

    public EndpointRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public void insert(UUID id, UUID tenantId, String url, String secret, List<String> eventTypes) {
        jdbc.sql("""
                        INSERT INTO endpoints (id, tenant_id, url, secret, event_types)
                        VALUES (:id, :tenantId, :url, :secret, string_to_array(:eventTypes, ','))
                        """)
                .param("id", id)
                .param("tenantId", tenantId)
                .param("url", url)
                .param("secret", secret)
                .param("eventTypes", String.join(",", eventTypes))
                .update();
    }

    public List<Endpoint> findByTenant(UUID tenantId, int circuitThreshold) {
        return jdbc.sql("SELECT " + COLUMNS + " FROM endpoints WHERE tenant_id = :tenantId ORDER BY created_at, id")
                .param("tenantId", tenantId)
                .param("threshold", circuitThreshold)
                .query(EndpointRepository::map)
                .list();
    }

    public Optional<Endpoint> findById(UUID tenantId, UUID id, int circuitThreshold) {
        return jdbc.sql("SELECT " + COLUMNS + " FROM endpoints WHERE tenant_id = :tenantId AND id = :id")
                .param("tenantId", tenantId)
                .param("id", id)
                .param("threshold", circuitThreshold)
                .query(EndpointRepository::map)
                .optional();
    }

    /** All endpoints, optionally only one, for the admin stats view. */
    public List<Endpoint> findAll(UUID onlyEndpointId, int circuitThreshold) {
        if (onlyEndpointId != null) {
            return jdbc.sql("SELECT " + COLUMNS + " FROM endpoints WHERE id = :id")
                    .param("id", onlyEndpointId)
                    .param("threshold", circuitThreshold)
                    .query(EndpointRepository::map)
                    .list();
        }
        return jdbc.sql("SELECT " + COLUMNS + " FROM endpoints ORDER BY created_at, id")
                .param("threshold", circuitThreshold)
                .query(EndpointRepository::map)
                .list();
    }

    /**
     * Makes {@code newSecret} the signing secret and keeps the old one signing too
     * until the grace period ends. Returns when the old secret stops being used.
     */
    public Optional<Instant> rotateSecret(UUID tenantId, UUID id, String newSecret, Duration grace) {
        return jdbc.sql("""
                        UPDATE endpoints
                        SET previous_secret = secret,
                            previous_secret_expires_at = now() + make_interval(secs => :graceSeconds),
                            secret = :newSecret,
                            updated_at = now()
                        WHERE tenant_id = :tenantId AND id = :id
                        RETURNING previous_secret_expires_at
                        """)
                .param("graceSeconds", grace.toMillis() / 1000.0)
                .param("newSecret", newSecret)
                .param("tenantId", tenantId)
                .param("id", id)
                .query((rs, rowNum) -> Rows.instant(rs, "previous_secret_expires_at"))
                .optional();
    }

    public boolean updateStatus(UUID tenantId, UUID id, String status) {
        return jdbc.sql("""
                        UPDATE endpoints SET status = :status, updated_at = now()
                        WHERE tenant_id = :tenantId AND id = :id
                        """)
                .param("status", status)
                .param("tenantId", tenantId)
                .param("id", id)
                .update() == 1;
    }

    private static Endpoint map(ResultSet rs, int rowNum) throws SQLException {
        return new Endpoint(
                Rows.uuid(rs, "id"),
                rs.getString("url"),
                Rows.commaList(rs, "event_types"),
                rs.getString("status"),
                rs.getString("circuit"),
                rs.getInt("consecutive_failures"),
                Rows.instant(rs, "paused_until"),
                Rows.instant(rs, "previous_secret_expires_at"),
                Rows.instant(rs, "created_at"));
    }
}
