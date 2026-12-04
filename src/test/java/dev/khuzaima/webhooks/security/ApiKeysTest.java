package dev.khuzaima.webhooks.security;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class ApiKeysTest {

    @Test
    void generatesPrefixedKeysWith256BitsOfRandomness() {
        String key = ApiKeys.generate();

        assertTrue(key.startsWith("whk_"));
        assertEquals("whk_".length() + 43, key.length(), "32 bytes = 43 base64url characters");
        assertNotEquals(key, ApiKeys.generate());
    }

    @Test
    void hashIsSha256InLowercaseHex() {
        assertEquals("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad", ApiKeys.hash("abc"));
    }

    @Test
    void extractsBearerTokens() {
        assertEquals("abc", BearerTokens.extract("Bearer abc"));
        assertEquals("abc", BearerTokens.extract("bearer   abc  "));
        assertNull(BearerTokens.extract(null));
        assertNull(BearerTokens.extract("Basic abc"));
        assertNull(BearerTokens.extract("Bearer "));
        assertNull(BearerTokens.extract("Bearerabc"));
    }

    @Test
    void comparesTokensSafely() {
        assertTrue(BearerTokens.constantTimeEquals("secret", "secret"));
        assertFalse(BearerTokens.constantTimeEquals("secret", "secreT"));
        assertFalse(BearerTokens.constantTimeEquals("secret", "secret-longer"));
        assertFalse(BearerTokens.constantTimeEquals("secret", null));
        assertFalse(BearerTokens.constantTimeEquals(null, "secret"));
    }
}
