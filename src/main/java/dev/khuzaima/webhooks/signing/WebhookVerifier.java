package dev.khuzaima.webhooks.signing;

import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.List;

/**
 * Receiver-side check of a signed webhook. This is the code a customer runs; it is
 * kept here so tests can prove that what the engine sends is verifiable.
 *
 * A request is accepted only if its timestamp is within the tolerance (default 5
 * minutes, which stops old captured requests from being replayed) and at least one
 * v1 signature matches one of the given secrets (which allows key rotation).
 */
public final class WebhookVerifier {

    public static final Duration DEFAULT_TOLERANCE = Duration.ofMinutes(5);

    private WebhookVerifier() {
    }

    public static void verify(
            List<String> secrets,
            String messageId,
            String timestampHeader,
            String signatureHeader,
            byte[] body,
            Instant now,
            Duration tolerance) {
        if (messageId == null || messageId.isBlank()) {
            throw new WebhookVerificationException("missing " + WebhookSigner.ID_HEADER + " header");
        }
        if (timestampHeader == null || timestampHeader.isBlank()) {
            throw new WebhookVerificationException("missing " + WebhookSigner.TIMESTAMP_HEADER + " header");
        }
        if (signatureHeader == null || signatureHeader.isBlank()) {
            throw new WebhookVerificationException("missing " + WebhookSigner.SIGNATURE_HEADER + " header");
        }
        long timestamp;
        try {
            timestamp = Long.parseLong(timestampHeader.trim());
        } catch (NumberFormatException e) {
            throw new WebhookVerificationException("invalid timestamp: " + timestampHeader);
        }
        long ageSeconds = now.getEpochSecond() - timestamp;
        if (ageSeconds > tolerance.toSeconds()) {
            throw new WebhookVerificationException("timestamp is too old (" + ageSeconds + "s); possible replay");
        }
        if (-ageSeconds > tolerance.toSeconds()) {
            throw new WebhookVerificationException("timestamp is too far in the future (" + -ageSeconds + "s)");
        }
        String[] entries = signatureHeader.trim().split(" +");
        for (String secret : secrets) {
            byte[] expected = WebhookSigner.hmac(WebhookSecrets.decode(secret), messageId, timestamp, body);
            for (String entry : entries) {
                int comma = entry.indexOf(',');
                if (comma < 0 || !entry.substring(0, comma).equals(WebhookSigner.VERSION)) {
                    continue;
                }
                byte[] given;
                try {
                    given = Base64.getDecoder().decode(entry.substring(comma + 1));
                } catch (IllegalArgumentException e) {
                    continue;
                }
                if (MessageDigest.isEqual(expected, given)) {
                    return;
                }
            }
        }
        throw new WebhookVerificationException("no signature matches any configured secret");
    }
}
