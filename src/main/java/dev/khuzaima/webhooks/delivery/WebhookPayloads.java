package dev.khuzaima.webhooks.delivery;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.util.RawValue;

/**
 * The JSON body a receiver gets:
 * <pre>{"id":"...","type":"order.paid","created_at":"2026-12-03T19:54:00.123456Z","data":{...}}</pre>
 * The payload is already valid JSON from PostgreSQL, so it is embedded as-is
 * instead of being parsed and re-serialized.
 */
public final class WebhookPayloads {

    private WebhookPayloads() {
    }

    public static byte[] envelope(ObjectMapper objectMapper, ClaimedDelivery delivery) {
        ObjectNode body = objectMapper.createObjectNode();
        body.put("id", delivery.eventId().toString());
        body.put("type", delivery.eventType());
        body.put("created_at", delivery.eventCreatedAt().toString());
        body.putRawValue("data", new RawValue(delivery.payloadJson()));
        try {
            return objectMapper.writeValueAsBytes(body);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("cannot serialize webhook body for event " + delivery.eventId(), e);
        }
    }
}
