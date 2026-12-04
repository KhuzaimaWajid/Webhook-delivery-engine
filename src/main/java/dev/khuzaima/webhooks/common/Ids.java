package dev.khuzaima.webhooks.common;

import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Time-ordered UUIDs (version 7, RFC 9562). The first 48 bits are the Unix time in
 * milliseconds, so new rows land at the right edge of B-tree indexes instead of at
 * random pages. IDs are identifiers, not secrets: access is always checked separately.
 */
public final class Ids {

    private Ids() {
    }

    public static UUID newId() {
        return newId(System.currentTimeMillis());
    }

    static UUID newId(long unixMillis) {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        long mostSignificant = (unixMillis & 0xFFFF_FFFF_FFFFL) << 16
                | 0x7000L                              // version 7
                | random.nextLong(1L << 12);           // 12 random bits
        long leastSignificant = random.nextLong() & 0x3FFF_FFFF_FFFF_FFFFL
                | 0x8000_0000_0000_0000L;              // IETF variant (binary 10)
        return new UUID(mostSignificant, leastSignificant);
    }

    /** Milliseconds since the epoch stored in a version 7 UUID. */
    public static long timestampMillis(UUID uuid) {
        if (uuid.version() != 7) {
            throw new IllegalArgumentException("not a version 7 UUID: " + uuid);
        }
        return uuid.getMostSignificantBits() >>> 16;
    }
}
