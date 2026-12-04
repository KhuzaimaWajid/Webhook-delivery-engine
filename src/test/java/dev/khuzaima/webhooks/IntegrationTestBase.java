package dev.khuzaima.webhooks;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.khuzaima.webhooks.config.AppProperties;
import dev.khuzaima.webhooks.delivery.DeliveryProcessor;
import dev.khuzaima.webhooks.delivery.DeliveryQueue;
import dev.khuzaima.webhooks.delivery.DeliveryWorker;
import dev.khuzaima.webhooks.support.TestApi;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;

/**
 * Base class for tests that need the real application and a real PostgreSQL.
 *
 * The container is started once per test JVM (singleton pattern) instead of once
 * per class, so the cached Spring context always points at a live database.
 * Testcontainers removes the container when the JVM exits.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("test")
public abstract class IntegrationTestBase {

    public static final String ADMIN_TOKEN = "test-admin-token";

    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

    static {
        POSTGRES.start();
    }

    @DynamicPropertySource
    static void databaseProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
    }

    @LocalServerPort
    protected int port;

    @Autowired
    protected JdbcClient jdbc;

    @Autowired
    protected ObjectMapper objectMapper;

    @Autowired
    protected DeliveryQueue queue;

    @Autowired
    protected DeliveryProcessor processor;

    @Autowired
    protected AppProperties properties;

    protected TestApi api;

    /** A worker that only runs when the test tells it to (runOnce) or starts it. */
    protected DeliveryWorker newWorker(String workerId) {
        return new DeliveryWorker(workerId, queue, processor, properties.worker());
    }

    /** Inserts {@code count} events with one PENDING delivery each, straight into the database. */
    protected void seedDeliveries(UUID tenantId, UUID endpointId, int count, String keyPrefix) {
        jdbc.sql("""
                        WITH ev AS (
                            INSERT INTO events (id, tenant_id, type, payload, idempotency_key)
                            SELECT gen_random_uuid(), :tenantId, 'order.paid', jsonb_build_object('n', g), :prefix || g
                            FROM generate_series(1, :count) g
                            RETURNING id
                        )
                        INSERT INTO deliveries (id, event_id, endpoint_id)
                        SELECT gen_random_uuid(), id, :endpointId FROM ev
                        """)
                .param("tenantId", tenantId)
                .param("prefix", keyPrefix)
                .param("count", count)
                .param("endpointId", endpointId)
                .update();
    }

    protected String deliveryStatus(UUID eventId) {
        return jdbc.sql("SELECT status FROM deliveries WHERE event_id = ?").param(eventId).query(String.class).single();
    }

    @BeforeEach
    void resetDatabaseAndClient() {
        jdbc.sql("TRUNCATE tenants, endpoints, events, deliveries, delivery_attempts RESTART IDENTITY CASCADE")
                .update();
        api = new TestApi("http://localhost:" + port, objectMapper, ADMIN_TOKEN);
    }

    protected long count(String sql, Object... positionalParams) {
        JdbcClient.StatementSpec statement = jdbc.sql(sql);
        for (Object param : positionalParams) {
            statement = statement.param(param);
        }
        return statement.query(Long.class).single();
    }
}
