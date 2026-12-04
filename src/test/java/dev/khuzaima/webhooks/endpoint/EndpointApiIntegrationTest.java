package dev.khuzaima.webhooks.endpoint;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.khuzaima.webhooks.IntegrationTestBase;
import dev.khuzaima.webhooks.support.TestApi.EndpointInfo;
import dev.khuzaima.webhooks.support.TestApi.Response;
import dev.khuzaima.webhooks.support.TestApi.TenantInfo;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class EndpointApiIntegrationTest extends IntegrationTestBase {

    @Test
    void createReturnsTheSigningSecretOnceAndListingNeverShowsIt() {
        TenantInfo tenant = api.createTenant("acme");

        EndpointInfo created = api.createEndpoint(tenant.apiKey(), "http://localhost:9/hook", List.of("order.paid"));
        Response list = api.get("/endpoints", tenant.apiKey());

        assertTrue(created.secret().startsWith("whsec_"));
        assertEquals(200, list.status());
        assertEquals(1, list.body().size());
        assertEquals(created.id().toString(), list.body().get(0).get("id").asText());
        assertEquals("order.paid", list.body().get(0).get("eventTypes").get(0).asText());
        assertEquals("CLOSED", list.body().get(0).get("circuit").asText());
        assertFalse(list.rawBody().contains("whsec_"), "secrets must never be listed");
    }

    @Test
    void rejectsUrlsThatAreNotHttp() {
        TenantInfo tenant = api.createTenant("acme");

        Response ftp = api.post("/endpoints", tenant.apiKey(), Map.of("url", "ftp://example.com/x", "eventTypes", List.of()));
        Response credentials = api.post("/endpoints", tenant.apiKey(), Map.of("url", "http://user:pw@example.com/", "eventTypes", List.of()));
        Response blank = api.post("/endpoints", tenant.apiKey(), Map.of("url", " ", "eventTypes", List.of()));
        Response badType = api.post("/endpoints", tenant.apiKey(), Map.of("url", "http://localhost:9/x", "eventTypes", List.of("bad type")));

        assertEquals(422, ftp.status());
        assertEquals("invalid_url", ftp.text("code"));
        assertEquals(422, credentials.status());
        assertEquals(400, blank.status());
        assertEquals(400, badType.status());
        assertEquals(0, count("SELECT count(*) FROM endpoints"));
    }

    @Test
    void rotatingTheSecretKeepsTheOldOneValidDuringTheGracePeriod() {
        TenantInfo tenant = api.createTenant("acme");
        EndpointInfo endpoint = api.createEndpoint(tenant.apiKey(), "http://localhost:9/hook", List.of());

        Response rotated = api.post("/endpoints/" + endpoint.id() + "/rotate-secret", tenant.apiKey(), null);

        assertEquals(200, rotated.status());
        String newSecret = rotated.text("secret");
        assertTrue(newSecret.startsWith("whsec_"));
        assertNotEquals(endpoint.secret(), newSecret);
        Instant previousExpiresAt = Instant.parse(rotated.text("previousSecretExpiresAt"));
        assertTrue(previousExpiresAt.isAfter(Instant.now().plusSeconds(3600)), "default grace is 24h");
        assertEquals(endpoint.secret(), jdbc.sql("SELECT previous_secret FROM endpoints WHERE id = ?")
                .param(endpoint.id()).query(String.class).single());
        assertEquals(newSecret, jdbc.sql("SELECT secret FROM endpoints WHERE id = ?")
                .param(endpoint.id()).query(String.class).single());
        Response details = api.get("/endpoints/" + endpoint.id(), tenant.apiKey());
        assertNotNull(details.text("previousSecretExpiresAt"));
    }

    @Test
    void disabledEndpointsReceiveNoNewDeliveries() {
        TenantInfo tenant = api.createTenant("acme");
        EndpointInfo endpoint = api.createEndpoint(tenant.apiKey(), "http://localhost:9/hook", List.of());

        Response disabled = api.post("/endpoints/" + endpoint.id() + "/disable", tenant.apiKey(), null);
        Response whileDisabled = api.publish(tenant.apiKey(), "k1", "order.paid", Map.of());
        Response enabled = api.post("/endpoints/" + endpoint.id() + "/enable", tenant.apiKey(), null);
        Response afterEnabled = api.publish(tenant.apiKey(), "k2", "order.paid", Map.of());

        assertEquals("DISABLED", disabled.text("status"));
        assertEquals(0, whileDisabled.body().get("deliveries").asInt());
        assertEquals("ACTIVE", enabled.text("status"));
        assertEquals(1, afterEnabled.body().get("deliveries").asInt());
    }

    @Test
    void tenantsCannotSeeOrChangeEachOthersEndpoints() {
        TenantInfo acme = api.createTenant("acme");
        TenantInfo globex = api.createTenant("globex");
        EndpointInfo endpoint = api.createEndpoint(acme.apiKey(), "http://localhost:9/hook", List.of());

        assertEquals(404, api.get("/endpoints/" + endpoint.id(), globex.apiKey()).status());
        assertEquals(404, api.post("/endpoints/" + endpoint.id() + "/rotate-secret", globex.apiKey(), null).status());
        assertEquals(404, api.post("/endpoints/" + endpoint.id() + "/disable", globex.apiKey(), null).status());
        assertEquals(0, api.get("/endpoints", globex.apiKey()).body().size());
    }

    @Test
    void endpointRoutesRequireAnApiKey() {
        assertEquals(401, api.get("/endpoints", null).status());
        assertEquals(401, api.post("/endpoints", null, Map.of("url", "http://localhost:9/x")).status());
    }
}
