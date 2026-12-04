package dev.khuzaima.webhooks.admin;

import dev.khuzaima.webhooks.common.ApiException;
import dev.khuzaima.webhooks.common.Ids;
import dev.khuzaima.webhooks.config.AppProperties;
import dev.khuzaima.webhooks.delivery.DeliveryRepository;
import dev.khuzaima.webhooks.delivery.DeliveryRepository.Attempt;
import dev.khuzaima.webhooks.delivery.DeliveryRepository.DeadLetter;
import dev.khuzaima.webhooks.delivery.DeliveryView;
import dev.khuzaima.webhooks.endpoint.Endpoint;
import dev.khuzaima.webhooks.endpoint.EndpointRepository;
import dev.khuzaima.webhooks.security.ApiKeys;
import dev.khuzaima.webhooks.tenant.Tenant;
import dev.khuzaima.webhooks.tenant.TenantRepository;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.stereotype.Service;

@Service
public class AdminService {

    public static final int MAX_LIST_LIMIT = 500;
    public static final int MAX_REPLAY_LIMIT = 10_000;

    private final TenantRepository tenants;
    private final DeliveryRepository deliveries;
    private final EndpointRepository endpoints;
    private final int circuitThreshold;

    public AdminService(TenantRepository tenants, DeliveryRepository deliveries, EndpointRepository endpoints,
                        AppProperties properties) {
        this.tenants = tenants;
        this.deliveries = deliveries;
        this.endpoints = endpoints;
        this.circuitThreshold = properties.circuitBreaker().failureThreshold();
    }

    public record CreatedTenant(UUID id, String name, String apiKey, Instant createdAt) {
    }

    public record DeliveryDetails(DeliveryView delivery, List<Attempt> attempts) {
    }

    public record Stats(Map<String, Long> deliveries, List<Endpoint> endpoints) {
    }

    public CreatedTenant createTenant(String name) {
        String apiKey = ApiKeys.generate();
        Tenant tenant = tenants.insert(Ids.newId(), name.trim(), ApiKeys.hash(apiKey));
        return new CreatedTenant(tenant.id(), tenant.name(), apiKey, tenant.createdAt());
    }

    public List<DeadLetter> deadLetters(UUID endpointId, int limit) {
        return deliveries.findDeadLetters(endpointId, Math.max(1, Math.min(limit, MAX_LIST_LIMIT)));
    }

    public DeliveryDetails delivery(UUID deliveryId) {
        DeliveryView view = deliveries.findById(deliveryId)
                .orElseThrow(() -> ApiException.notFound("Delivery " + deliveryId + " not found."));
        return new DeliveryDetails(view, deliveries.findAttempts(deliveryId));
    }

    public void replay(UUID deliveryId) {
        switch (deliveries.replay(deliveryId)) {
            case REPLAYED -> {
                return;
            }
            case NOT_FOUND -> throw ApiException.notFound("Delivery " + deliveryId + " not found.");
            case NOT_REPLAYABLE -> throw ApiException.conflict("not_replayable",
                    "Only DEAD or DELIVERED deliveries can be replayed; this one is still queued or in flight.");
        }
    }

    public int replayDeadLetters(UUID endpointId, Integer limit) {
        int effective = limit == null ? 1000 : Math.max(1, Math.min(limit, MAX_REPLAY_LIMIT));
        return deliveries.replayDeadLetters(endpointId, effective);
    }

    public Stats stats(UUID endpointId) {
        return new Stats(deliveries.countByStatus(endpointId), endpoints.findAll(endpointId, circuitThreshold));
    }
}
