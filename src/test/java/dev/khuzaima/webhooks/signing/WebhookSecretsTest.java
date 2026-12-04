package dev.khuzaima.webhooks.signing;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Base64;
import org.junit.jupiter.api.Test;

class WebhookSecretsTest {

    @Test
    void generatesWhsecPrefixedSecretsOf32Bytes() {
        String secret = WebhookSecrets.generate();

        assertTrue(secret.startsWith("whsec_"));
        assertEquals(32, WebhookSecrets.decode(secret).length);
        assertNotEquals(secret, WebhookSecrets.generate());
    }

    @Test
    void decodesWithOrWithoutThePrefix() {
        byte[] key = {1, 2, 3, 4, 5};
        String encoded = Base64.getEncoder().encodeToString(key);

        assertArrayEquals(key, WebhookSecrets.decode("whsec_" + encoded));
        assertArrayEquals(key, WebhookSecrets.decode(encoded));
    }

    @Test
    void rejectsInvalidSecrets() {
        assertThrows(IllegalArgumentException.class, () -> WebhookSecrets.decode(null));
        assertThrows(IllegalArgumentException.class, () -> WebhookSecrets.decode(""));
        assertThrows(IllegalArgumentException.class, () -> WebhookSecrets.decode("whsec_"));
        assertThrows(IllegalArgumentException.class, () -> WebhookSecrets.decode("whsec_***not base64***"));
    }
}
