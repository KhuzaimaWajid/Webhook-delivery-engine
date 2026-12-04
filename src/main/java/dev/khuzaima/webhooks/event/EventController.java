package dev.khuzaima.webhooks.event;

import com.fasterxml.jackson.databind.JsonNode;
import dev.khuzaima.webhooks.endpoint.EventTypes;
import dev.khuzaima.webhooks.event.EventService.EventDetails;
import dev.khuzaima.webhooks.event.EventService.PublishResult;
import dev.khuzaima.webhooks.security.ApiKeyInterceptor;
import dev.khuzaima.webhooks.tenant.Tenant;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/events")
public class EventController {

    public static final String IDEMPOTENCY_KEY_HEADER = "Idempotency-Key";
    public static final String REPLAYED_HEADER = "Idempotent-Replayed";

    private final EventService eventService;

    public EventController(EventService eventService) {
        this.eventService = eventService;
    }

    public record PublishEventRequest(
            @NotBlank @Size(max = 100) @Pattern(regexp = EventTypes.PATTERN, message = EventTypes.PATTERN_MESSAGE) String type,
            JsonNode payload) {
    }

    public record PublishEventResponse(UUID eventId, int deliveries, boolean replayed) {
    }

    /**
     * Stores the event and returns 202 right away; delivery happens in the workers.
     * Sending the same Idempotency-Key again returns the original event instead of
     * creating a duplicate, so clients can retry safely after a timeout.
     */
    @PostMapping
    public ResponseEntity<PublishEventResponse> publish(
            @RequestAttribute(ApiKeyInterceptor.TENANT_ATTRIBUTE) Tenant tenant,
            @RequestHeader(name = IDEMPOTENCY_KEY_HEADER, required = false) String idempotencyKey,
            @Valid @RequestBody PublishEventRequest request) {
        PublishResult result = eventService.publish(tenant, idempotencyKey, request.type(), request.payload());
        return ResponseEntity.accepted()
                .header(REPLAYED_HEADER, Boolean.toString(result.replayed()))
                .body(new PublishEventResponse(result.eventId(), result.deliveries(), result.replayed()));
    }

    @GetMapping("/{id}")
    public EventDetails get(
            @RequestAttribute(ApiKeyInterceptor.TENANT_ATTRIBUTE) Tenant tenant,
            @PathVariable("id") UUID id) {
        return eventService.get(tenant, id);
    }
}
