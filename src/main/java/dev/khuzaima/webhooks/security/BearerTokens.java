package dev.khuzaima.webhooks.security;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;

/** Parsing and comparison helpers for {@code Authorization: Bearer <token>}. */
public final class BearerTokens {

    private static final String SCHEME = "bearer ";

    private BearerTokens() {
    }

    /** Returns the token, or null when the header is missing or not a bearer token. */
    public static String extract(String authorizationHeader) {
        if (authorizationHeader == null || authorizationHeader.length() <= SCHEME.length()) {
            return null;
        }
        if (!authorizationHeader.regionMatches(true, 0, SCHEME, 0, SCHEME.length())) {
            return null;
        }
        String token = authorizationHeader.substring(SCHEME.length()).trim();
        return token.isEmpty() ? null : token;
    }

    /** Compares in constant time so response timing does not leak how much of a token matched. */
    public static boolean constantTimeEquals(String expected, String actual) {
        if (expected == null || actual == null) {
            return false;
        }
        return MessageDigest.isEqual(
                expected.getBytes(StandardCharsets.UTF_8),
                actual.getBytes(StandardCharsets.UTF_8));
    }
}
