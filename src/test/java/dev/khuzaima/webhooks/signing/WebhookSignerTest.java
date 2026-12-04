package dev.khuzaima.webhooks.signing;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;

class WebhookSignerTest {

    private static final byte[] BODY = "{\"id\":\"e1\",\"type\":\"order.paid\"}".getBytes(StandardCharsets.UTF_8);

    @Test
    void matchesTheStandardWebhooksReferenceVector() {
        // Test vector published with the Standard Webhooks spec (standardwebhooks.com).
        String header = WebhookSigner.signatureHeader(
                List.of("whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw"),
                "msg_p5jXN8AQM9LWM0D4loKWxJek",
                1614265330L,
                "{\"test\": 2432232314}".getBytes(StandardCharsets.UTF_8));

        assertEquals("v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE=", header);
    }

    @Test
    void signsOncePerActiveSecretSoKeysCanRotateWithoutDowntime() {
        String oldSecret = WebhookSecrets.generate();
        String newSecret = WebhookSecrets.generate();
        long timestamp = Instant.now().getEpochSecond();

        String header = WebhookSigner.signatureHeader(List.of(newSecret, oldSecret), "evt_1", timestamp, BODY);

        assertEquals(2, header.split(" ").length);
        Instant now = Instant.ofEpochSecond(timestamp);
        assertDoesNotThrow(() -> WebhookVerifier.verify(List.of(oldSecret), "evt_1", Long.toString(timestamp), header, BODY, now, Duration.ofMinutes(5)));
        assertDoesNotThrow(() -> WebhookVerifier.verify(List.of(newSecret), "evt_1", Long.toString(timestamp), header, BODY, now, Duration.ofMinutes(5)));
    }

    @Test
    void theIdTimestampAndBodyAreAllCoveredByTheSignature() {
        String secret = WebhookSecrets.generate();
        String base = WebhookSigner.signatureHeader(List.of(secret), "evt_1", 1000L, BODY);

        assertNotEquals(base, WebhookSigner.signatureHeader(List.of(secret), "evt_2", 1000L, BODY));
        assertNotEquals(base, WebhookSigner.signatureHeader(List.of(secret), "evt_1", 1001L, BODY));
        assertNotEquals(base, WebhookSigner.signatureHeader(List.of(secret), "evt_1", 1000L, "{}".getBytes(StandardCharsets.UTF_8)));
        assertEquals(base, WebhookSigner.signatureHeader(List.of(secret), "evt_1", 1000L, BODY), "signing is deterministic");
    }

    @Test
    void needsAtLeastOneSecret() {
        assertThrows(IllegalArgumentException.class, () -> WebhookSigner.signatureHeader(List.of(), "evt_1", 1L, BODY));
    }
}
