package dev.khuzaima.webhooks.signing;

import java.nio.charset.StandardCharsets;
import java.security.InvalidKeyException;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;
import java.util.List;
import java.util.StringJoiner;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * Signs webhooks the Standard Webhooks way (standardwebhooks.com):
 *
 * <pre>
 *   webhook-id:        the event id (same on every retry, receivers dedupe on it)
 *   webhook-timestamp: Unix seconds when this attempt was signed
 *   webhook-signature: "v1,&lt;base64 HMAC-SHA256 of  id + "." + timestamp + "." + body&gt;"
 * </pre>
 *
 * The id is part of the signed content on purpose. If only timestamp + body were
 * signed, an attacker could replay a captured request inside the freshness window
 * with a new webhook-id and get past the receiver's duplicate check.
 *
 * Every attempt is signed at send time with a fresh timestamp, so a retry hours
 * later is not rejected as stale. During a secret rotation the header carries one
 * signature per active secret, separated by spaces; receivers accept any match.
 */
public final class WebhookSigner {

    public static final String ID_HEADER = "webhook-id";
    public static final String TIMESTAMP_HEADER = "webhook-timestamp";
    public static final String SIGNATURE_HEADER = "webhook-signature";
    public static final String VERSION = "v1";

    private static final String ALGORITHM = "HmacSHA256";

    private WebhookSigner() {
    }

    /** The webhook-signature header value: one "v1,&lt;signature&gt;" per secret, space-separated. */
    public static String signatureHeader(List<String> secrets, String messageId, long timestampSeconds, byte[] body) {
        if (secrets.isEmpty()) {
            throw new IllegalArgumentException("at least one signing secret is required");
        }
        StringJoiner header = new StringJoiner(" ");
        for (String secret : secrets) {
            byte[] signature = hmac(WebhookSecrets.decode(secret), messageId, timestampSeconds, body);
            header.add(VERSION + "," + Base64.getEncoder().encodeToString(signature));
        }
        return header.toString();
    }

    public static byte[] hmac(byte[] key, String messageId, long timestampSeconds, byte[] body) {
        try {
            Mac mac = Mac.getInstance(ALGORITHM);
            mac.init(new SecretKeySpec(key, ALGORITHM));
            mac.update((messageId + "." + timestampSeconds + ".").getBytes(StandardCharsets.UTF_8));
            mac.update(body);
            return mac.doFinal();
        } catch (NoSuchAlgorithmException | InvalidKeyException e) {
            throw new IllegalStateException("HmacSHA256 is always available in the JDK", e);
        }
    }
}
