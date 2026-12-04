package dev.khuzaima.webhooks.admin;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.khuzaima.webhooks.IntegrationTestBase;
import dev.khuzaima.webhooks.security.ApiKeys;
import dev.khuzaima.webhooks.support.TestApi.Response;
import java.util.Map;
import org.junit.jupiter.api.Test;

class AdminAuthIntegrationTest extends IntegrationTestBase {

    @Test
    void adminRoutesRequireTheAdminToken() {
        Response noToken = api.post("/admin/tenants", null, Map.of("name", "acme"));
        Response wrongToken = api.post("/admin/tenants", "not-the-token", Map.of("name", "acme"));

        assertEquals(401, noToken.status());
        assertEquals(401, wrongToken.status());
        assertEquals(0, count("SELECT count(*) FROM tenants"));
    }

    @Test
    void tenantApiKeysCannotCallAdminRoutes() {
        String apiKey = api.createTenant("acme").apiKey();

        assertEquals(401, api.post("/admin/tenants", apiKey, Map.of("name", "evil")).status());
    }

    @Test
    void createdTenantGetsAWorkingApiKeyThatIsStoredOnlyAsAHash() {
        Response created = api.post("/admin/tenants", api.adminToken(), Map.of("name", "acme"));

        assertEquals(201, created.status());
        String apiKey = created.text("apiKey");
        assertTrue(apiKey.startsWith("whk_"));
        String stored = jdbc.sql("SELECT api_key_hash FROM tenants").query(String.class).single();
        assertNotEquals(apiKey, stored);
        assertEquals(ApiKeys.hash(apiKey), stored);
        assertEquals(200, api.get("/endpoints", apiKey).status());
    }

    @Test
    void validatesTheTenantName() {
        Response blank = api.post("/admin/tenants", api.adminToken(), Map.of("name", ""));

        assertEquals(400, blank.status());
        assertEquals("validation_failed", blank.text("code"));
    }
}
