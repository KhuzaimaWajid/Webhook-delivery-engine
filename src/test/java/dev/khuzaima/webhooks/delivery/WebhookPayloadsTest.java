package dev.khuzaima.webhooks.delivery;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class WebhookPayloadsTest {

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    void wrapsThePayloadInAnEnvelopeWithIdTypeAndTime() throws Exception {
        UUID eventId = UUID.randomUUID();
        ClaimedDelivery delivery = new ClaimedDelivery(UUID.randomUUID(), 1, UUID.randomUUID(), false,
                eventId, "order.paid", "{\"orderId\": 42, \"items\": [1, 2]}",
                Instant.parse("2026-12-03T19:54:00.123456Z"), UUID.randomUUID(), "http://example.com", List.of("whsec_AAAA"));

        JsonNode body = objectMapper.readTree(WebhookPayloads.envelope(objectMapper, delivery));

        assertEquals(eventId.toString(), body.get("id").asText());
        assertEquals("order.paid", body.get("type").asText());
        assertEquals("2026-12-03T19:54:00.123456Z", body.get("created_at").asText());
        assertEquals(42, body.get("data").get("orderId").asInt());
        assertEquals(2, body.get("data").get("items").size());
        assertEquals(4, body.size());
    }
}
