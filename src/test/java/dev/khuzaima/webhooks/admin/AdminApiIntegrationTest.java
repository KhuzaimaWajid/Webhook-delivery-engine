package dev.khuzaima.webhooks.admin;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.fasterxml.jackson.databind.JsonNode;
import dev.khuzaima.webhooks.IntegrationTestBase;
import dev.khuzaima.webhooks.support.TestApi.Response;
import dev.khuzaima.webhooks.support.TestApi.TenantInfo;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class AdminApiIntegrationTest extends IntegrationTestBase {

    @Test
    void statsCountDeliveriesByStatusAndShowEveryCircuit() {
        TenantInfo tenant = api.createTenant("acme");
        UUID first = api.createEndpoint(tenant.apiKey(), "http://localhost:9/a", List.of()).id();
        UUID second = api.createEndpoint(tenant.apiKey(), "http://localhost:9/b", List.of()).id();
        seedDeliveries(tenant.id(), first, 4, "a");
        seedDeliveries(tenant.id(), second, 2, "b");
        jdbc.sql("UPDATE deliveries SET status = 'DELIVERED', delivered_at = now() WHERE id IN (SELECT id FROM deliveries WHERE endpoint_id = ? LIMIT 3)")
                .param(first).update();
        jdbc.sql("UPDATE deliveries SET status = 'DEAD', dead_at = now() WHERE endpoint_id = ?").param(second).update();
        jdbc.sql("UPDATE endpoints SET consecutive_failures = 9, paused_until = now() + interval '1 minute' WHERE id = ?")
                .param(second).update();

        Response all = api.get("/admin/stats", api.adminToken());
        Response onlyFirst = api.get("/admin/stats?endpointId=" + first, api.adminToken());

        assertEquals(200, all.status());
        JsonNode counts = all.body().get("deliveries");
        assertEquals(1, counts.get("PENDING").asInt());
        assertEquals(0, counts.get("IN_FLIGHT").asInt());
        assertEquals(3, counts.get("DELIVERED").asInt());
        assertEquals(2, counts.get("DEAD").asInt());
        assertEquals(2, all.body().get("endpoints").size());
        assertEquals("OPEN", all.body().get("endpoints").get(1).get("circuit").asText());
        assertEquals(3, onlyFirst.body().get("deliveries").get("DELIVERED").asInt());
        assertEquals(0, onlyFirst.body().get("deliveries").get("DEAD").asInt());
        assertEquals(1, onlyFirst.body().get("endpoints").size());
    }

    @Test
    void deadLettersCanBeFilteredByEndpoint() {
        TenantInfo tenant = api.createTenant("acme");
        UUID first = api.createEndpoint(tenant.apiKey(), "http://localhost:9/a", List.of()).id();
        UUID second = api.createEndpoint(tenant.apiKey(), "http://localhost:9/b", List.of()).id();
        seedDeliveries(tenant.id(), first, 2, "a");
        seedDeliveries(tenant.id(), second, 1, "b");
        jdbc.sql("UPDATE deliveries SET status = 'DEAD', dead_at = now(), attempt_count = 3").update();

        assertEquals(3, api.get("/admin/dead-letters", api.adminToken()).body().size());
        assertEquals(2, api.get("/admin/dead-letters?endpointId=" + first, api.adminToken()).body().size());
        assertEquals(1, api.get("/admin/dead-letters?limit=1", api.adminToken()).body().size());
    }

    @Test
    void everyAdminRouteNeedsTheAdminToken() {
        UUID anyId = UUID.randomUUID();

        assertEquals(401, api.get("/admin/stats", null).status());
        assertEquals(401, api.get("/admin/dead-letters", null).status());
        assertEquals(401, api.get("/admin/deliveries/" + anyId, null).status());
        assertEquals(401, api.post("/admin/deliveries/" + anyId + "/replay", null, null).status());
        assertEquals(401, api.post("/admin/dead-letters/replay", "wrong-token", Map.of()).status());
        assertEquals(404, api.get("/admin/deliveries/" + anyId, api.adminToken()).status());
    }
}
