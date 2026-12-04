package dev.khuzaima.webhooks.signing;

import java.security.SecureRandom;
import java.util.Base64;

/**
 * Endpoint signing secrets in the Standard Webhooks format: "whsec_" followed by
 * base64 of 32 random bytes. The HMAC key is the decoded bytes, not the text.
 */
public final class WebhookSecrets {

    public static final String PREFIX = "whsec_";
    private static final SecureRandom RANDOM = new SecureRandom();

    private WebhookSecrets() {
    }

    public static String generate() {
        byte[] key = new byte[32];
        RANDOM.nextBytes(key);
        return PREFIX + Base64.getEncoder().encodeToString(key);
    }

    /** Returns the raw HMAC key. Accepts the secret with or without the "whsec_" prefix. */
    public static byte[] decode(String secret) {
        if (secret == null || secret.isBlank()) {
            throw new IllegalArgumentException("signing secret is empty");
        }
        String encoded = secret.startsWith(PREFIX) ? secret.substring(PREFIX.length()) : secret;
        byte[] key;
        try {
            key = Base64.getDecoder().decode(encoded);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("signing secret is not valid base64 after the '" + PREFIX + "' prefix", e);
        }
        if (key.length == 0) {
            throw new IllegalArgumentException("signing secret decodes to zero bytes");
        }
        return key;
    }
}
