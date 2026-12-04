package dev.khuzaima.webhooks.signing;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;

class WebhookVerifierTest {

    private static final Duration TOLERANCE = Duration.ofMinutes(5);
    private static final String SECRET = WebhookSecrets.generate();
    private static final byte[] BODY = "{\"id\":\"evt_1\",\"data\":{\"amount\":100}}".getBytes(StandardCharsets.UTF_8);
    private static final Instant NOW = Instant.parse("2026-12-03T20:00:00Z");
    private static final long TS = NOW.getEpochSecond();

    private static String sign(String secret, String id, long timestamp, byte[] body) {
        return WebhookSigner.signatureHeader(List.of(secret), id, timestamp, body);
    }

    private static void verify(String id, long timestamp, String signature, byte[] body) {
        WebhookVerifier.verify(List.of(SECRET), id, Long.toString(timestamp), signature, body, NOW, TOLERANCE);
    }

    @Test
    void acceptsACorrectlySignedRequest() {
        assertDoesNotThrow(() -> verify("evt_1", TS, sign(SECRET, "evt_1", TS, BODY), BODY));
    }

    @Test
    void rejectsATamperedBody() {
        String signature = sign(SECRET, "evt_1", TS, BODY);
        byte[] tampered = "{\"id\":\"evt_1\",\"data\":{\"amount\":999}}".getBytes(StandardCharsets.UTF_8);

        assertThrows(WebhookVerificationException.class, () -> verify("evt_1", TS, signature, tampered));
    }

    @Test
    void rejectsAReplayThatSwapsTheMessageId() {
        String signature = sign(SECRET, "evt_1", TS, BODY);

        assertThrows(WebhookVerificationException.class, () -> verify("evt_2", TS, signature, BODY));
    }

    @Test
    void rejectsOldAndFutureTimestamps() {
        long sixMinutesAgo = TS - 360;
        long sixMinutesAhead = TS + 360;

        WebhookVerificationException old = assertThrows(WebhookVerificationException.class,
                () -> verify("evt_1", sixMinutesAgo, sign(SECRET, "evt_1", sixMinutesAgo, BODY), BODY));
        assertTrue(old.getMessage().contains("too old"));
        assertThrows(WebhookVerificationException.class,
                () -> verify("evt_1", sixMinutesAhead, sign(SECRET, "evt_1", sixMinutesAhead, BODY), BODY));
        assertDoesNotThrow(() -> verify("evt_1", TS - 299, sign(SECRET, "evt_1", TS - 299, BODY), BODY));
    }

    @Test
    void rejectsTheWrongSecret() {
        String signature = sign(WebhookSecrets.generate(), "evt_1", TS, BODY);

        assertThrows(WebhookVerificationException.class, () -> verify("evt_1", TS, signature, BODY));
    }

    @Test
    void acceptsAnyMatchingEntryAndIgnoresUnknownVersions() {
        String valid = sign(SECRET, "evt_1", TS, BODY);

        assertDoesNotThrow(() -> verify("evt_1", TS, "v2,abc " + valid, BODY));
        assertDoesNotThrow(() -> verify("evt_1", TS, "v1,!!notbase64!! " + valid, BODY));
        assertThrows(WebhookVerificationException.class, () -> verify("evt_1", TS, "v2," + valid.substring(3), BODY));
    }

    @Test
    void rejectsMissingOrMalformedHeaders() {
        String signature = sign(SECRET, "evt_1", TS, BODY);

        assertThrows(WebhookVerificationException.class,
                () -> WebhookVerifier.verify(List.of(SECRET), null, Long.toString(TS), signature, BODY, NOW, TOLERANCE));
        assertThrows(WebhookVerificationException.class,
                () -> WebhookVerifier.verify(List.of(SECRET), "evt_1", null, signature, BODY, NOW, TOLERANCE));
        assertThrows(WebhookVerificationException.class,
                () -> WebhookVerifier.verify(List.of(SECRET), "evt_1", "yesterday", signature, BODY, NOW, TOLERANCE));
        assertThrows(WebhookVerificationException.class,
                () -> WebhookVerifier.verify(List.of(SECRET), "evt_1", Long.toString(TS), "", BODY, NOW, TOLERANCE));
    }
}
