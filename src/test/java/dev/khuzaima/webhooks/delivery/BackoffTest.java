package dev.khuzaima.webhooks.delivery;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.HashSet;
import java.util.Set;
import org.junit.jupiter.api.Test;

class BackoffTest {

    private final Backoff backoff = new Backoff(Duration.ofSeconds(1), Duration.ofSeconds(60), 2.0);

    @Test
    void baseDelayDoublesUntilTheCap() {
        assertEquals(Duration.ofSeconds(1), backoff.baseDelay(1));
        assertEquals(Duration.ofSeconds(2), backoff.baseDelay(2));
        assertEquals(Duration.ofSeconds(4), backoff.baseDelay(3));
        assertEquals(Duration.ofSeconds(32), backoff.baseDelay(6));
        assertEquals(Duration.ofSeconds(60), backoff.baseDelay(7));
        assertEquals(Duration.ofSeconds(60), backoff.baseDelay(500), "no overflow for huge attempt counts");
    }

    @Test
    void jitterKeepsTheDelayBetweenHalfAndAllOfTheBase() {
        assertEquals(Duration.ofMillis(2000), backoff.delay(3, null, 0.0));
        assertEquals(Duration.ofMillis(3000), backoff.delay(3, null, 0.5));
        assertTrue(backoff.delay(3, null, 0.999999).toMillis() < 4000);
        assertTrue(backoff.delay(3, null, 0.999999).toMillis() >= 3999);
    }

    @Test
    void retriesAreSpreadOutSoTheyDoNotArriveTogether() {
        Set<Long> distinct = new HashSet<>();
        for (int i = 0; i < 1000; i++) {
            long millis = backoff.delay(5, null).toMillis();
            assertTrue(millis >= 8000 && millis < 16000, "delay " + millis + " outside [8s, 16s)");
            distinct.add(millis);
        }
        assertTrue(distinct.size() > 500, "only " + distinct.size() + " distinct delays out of 1000");
    }

    @Test
    void retryAfterIsAMinimumButNeverExceedsTheCap() {
        assertEquals(Duration.ofSeconds(30), backoff.delay(1, Duration.ofSeconds(30), 0.0));
        assertEquals(Duration.ofSeconds(60), backoff.delay(1, Duration.ofHours(5), 0.0));
        assertEquals(Duration.ofMillis(2000), backoff.delay(3, Duration.ofSeconds(1), 0.0), "a shorter hint does not shorten our delay");
    }

    @Test
    void rejectsInvalidSettings() {
        assertThrows(IllegalArgumentException.class, () -> new Backoff(Duration.ZERO, Duration.ofSeconds(1), 2.0));
        assertThrows(IllegalArgumentException.class, () -> new Backoff(Duration.ofSeconds(2), Duration.ofSeconds(1), 2.0));
        assertThrows(IllegalArgumentException.class, () -> new Backoff(Duration.ofSeconds(1), Duration.ofSeconds(2), 0.5));
    }
}
