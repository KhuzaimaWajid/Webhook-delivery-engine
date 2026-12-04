package dev.khuzaima.webhooks.event;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.khuzaima.webhooks.common.ApiException;
import dev.khuzaima.webhooks.common.Ids;
import dev.khuzaima.webhooks.config.AppProperties;
import dev.khuzaima.webhooks.delivery.DeliveryRepository;
import dev.khuzaima.webhooks.delivery.DeliveryView;
import dev.khuzaima.webhooks.event.EventRepository.ExistingEvent;
import dev.khuzaima.webhooks.event.EventRepository.StoredEvent;
import dev.khuzaima.webhooks.tenant.Tenant;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Accepting events. The API only stores: it writes the event and one delivery row
 * per subscribed endpoint in a single transaction and returns. It never calls a
 * customer URL, so a slow customer can never slow down ingestion.
 */
@Service
public class EventService {

    public static final int MAX_IDEMPOTENCY_KEY_LENGTH = 255;

    private final EventRepository events;
    private final DeliveryRepository deliveries;
    private final TransactionTemplate transactions;
    private final ObjectMapper objectMapper;
    private final int maxPayloadBytes;

    public EventService(
            EventRepository events,
            DeliveryRepository deliveries,
            TransactionTemplate transactions,
            ObjectMapper objectMapper,
            AppProperties properties) {
        this.events = events;
        this.deliveries = deliveries;
        this.transactions = transactions;
        this.objectMapper = objectMapper;
        this.maxPayloadBytes = properties.api().maxPayloadBytes();
    }

    public record PublishResult(UUID eventId, int deliveries, boolean replayed) {
    }

    public record EventDetails(UUID id, String type, JsonNode payload, Instant createdAt, List<DeliveryView> deliveries) {
    }

    public PublishResult publish(Tenant tenant, String idempotencyKey, String type, JsonNode payload) {
        if (idempotencyKey == null || idempotencyKey.isBlank()) {
            throw ApiException.badRequest("missing_idempotency_key",
                    "The Idempotency-Key header is required, so retried requests never create duplicate events.");
        }
        if (idempotencyKey.length() > MAX_IDEMPOTENCY_KEY_LENGTH) {
            throw ApiException.badRequest("invalid_idempotency_key",
                    "Idempotency-Key must be at most " + MAX_IDEMPOTENCY_KEY_LENGTH + " characters.");
        }
        if (payload == null || !payload.isObject()) {
            throw ApiException.badRequest("invalid_payload", "payload must be a JSON object.");
        }
        String payloadJson = payload.toString();
        if (payloadJson.contains("\\u0000")) {
            throw ApiException.badRequest("invalid_payload", "payload must not contain \\u0000 characters.");
        }
        if (payloadJson.getBytes(StandardCharsets.UTF_8).length > maxPayloadBytes) {
            throw ApiException.payloadTooLarge("payload is larger than " + maxPayloadBytes + " bytes.");
        }
        return transactions.execute(status -> store(tenant, idempotencyKey, type, payloadJson));
    }

    private PublishResult store(Tenant tenant, String idempotencyKey, String type, String payloadJson) {
        UUID eventId = Ids.newId();
        if (events.insertIfAbsent(eventId, tenant.id(), type, payloadJson, idempotencyKey)) {
            int created = deliveries.fanOut(eventId, tenant.id(), type);
            return new PublishResult(eventId, created, false);
        }
        ExistingEvent existing = events.findByIdempotencyKey(tenant.id(), idempotencyKey, type, payloadJson)
                .orElseThrow(() -> new IllegalStateException("idempotency key conflict but no event found"));
        if (!existing.sameType() || !existing.samePayload()) {
            throw ApiException.unprocessable("idempotency_key_reused",
                    "This Idempotency-Key was already used for a different event. Use a new key for a new event.");
        }
        return new PublishResult(existing.id(), deliveries.countForEvent(existing.id()), true);
    }

    public EventDetails get(Tenant tenant, UUID eventId) {
        StoredEvent event = events.findById(tenant.id(), eventId)
                .orElseThrow(() -> ApiException.notFound("Event " + eventId + " not found."));
        try {
            JsonNode payload = objectMapper.readTree(event.payloadJson());
            return new EventDetails(event.id(), event.type(), payload, event.createdAt(), deliveries.findByEvent(event.id()));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("stored payload of event " + eventId + " is not valid JSON", e);
        }
    }
}
