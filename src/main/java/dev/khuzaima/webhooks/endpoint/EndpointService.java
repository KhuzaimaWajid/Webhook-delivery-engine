package dev.khuzaima.webhooks.endpoint;

import dev.khuzaima.webhooks.common.ApiException;
import dev.khuzaima.webhooks.common.Ids;
import dev.khuzaima.webhooks.config.AppProperties;
import dev.khuzaima.webhooks.security.UnsafeUrlException;
import dev.khuzaima.webhooks.security.UrlPolicy;
import dev.khuzaima.webhooks.signing.WebhookSecrets;
import dev.khuzaima.webhooks.tenant.Tenant;
import java.net.URI;
import java.time.Instant;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.UUID;
import org.springframework.stereotype.Service;

@Service
public class EndpointService {

    private final EndpointRepository endpoints;
    private final UrlPolicy urlPolicy;
    private final AppProperties properties;

    public EndpointService(EndpointRepository endpoints, UrlPolicy urlPolicy, AppProperties properties) {
        this.endpoints = endpoints;
        this.urlPolicy = urlPolicy;
        this.properties = properties;
    }

    public record CreatedEndpoint(UUID id, String url, List<String> eventTypes, String secret) {
    }

    public record RotatedSecret(String secret, Instant previousSecretExpiresAt) {
    }

    public CreatedEndpoint create(Tenant tenant, String url, List<String> eventTypes) {
        URI uri;
        try {
            uri = urlPolicy.check(url);
        } catch (UnsafeUrlException e) {
            throw ApiException.unprocessable("invalid_url", "Endpoint URL rejected: " + e.getMessage());
        }
        List<String> types = eventTypes == null ? List.of() : List.copyOf(new LinkedHashSet<>(eventTypes));
        UUID id = Ids.newId();
        String secret = WebhookSecrets.generate();
        endpoints.insert(id, tenant.id(), uri.toString(), secret, types);
        return new CreatedEndpoint(id, uri.toString(), types, secret);
    }

    public List<Endpoint> list(Tenant tenant) {
        return endpoints.findByTenant(tenant.id(), threshold());
    }

    public Endpoint get(Tenant tenant, UUID endpointId) {
        return endpoints.findById(tenant.id(), endpointId, threshold())
                .orElseThrow(() -> ApiException.notFound("Endpoint " + endpointId + " not found."));
    }

    public RotatedSecret rotateSecret(Tenant tenant, UUID endpointId) {
        String newSecret = WebhookSecrets.generate();
        Instant previousExpiresAt = endpoints
                .rotateSecret(tenant.id(), endpointId, newSecret, properties.api().secretRotationGrace())
                .orElseThrow(() -> ApiException.notFound("Endpoint " + endpointId + " not found."));
        return new RotatedSecret(newSecret, previousExpiresAt);
    }

    /** Disabled endpoints get no new deliveries and their queued deliveries wait until re-enabled. */
    public Endpoint setEnabled(Tenant tenant, UUID endpointId, boolean enabled) {
        if (!endpoints.updateStatus(tenant.id(), endpointId, enabled ? "ACTIVE" : "DISABLED")) {
            throw ApiException.notFound("Endpoint " + endpointId + " not found.");
        }
        return get(tenant, endpointId);
    }

    private int threshold() {
        return properties.circuitBreaker().failureThreshold();
    }
}
