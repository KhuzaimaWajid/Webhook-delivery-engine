package dev.khuzaima.webhooks.delivery;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Exponential backoff with "equal jitter": after the n-th failed attempt the base
 * delay is initial * multiplier^(n-1), capped at max; the actual delay is half of
 * that base plus a random amount up to the other half.
 *
 * Why jitter: when a receiver comes back after an outage, retries that were all
 * scheduled for the same moment would hit it at once and knock it over again (a
 * retry storm). Random spread avoids that. Why only half random: a failing
 * endpoint always gets at least half the base delay to recover.
 *
 * A Retry-After hint from the receiver (429/503) is respected as a minimum, but
 * never beyond the cap.
 */
public final class Backoff {

    private final long initialMillis;
    private final long maxMillis;
    private final double multiplier;

    public Backoff(Duration initial, Duration max, double multiplier) {
        if (initial.isNegative() || initial.isZero() || max.compareTo(initial) < 0 || multiplier < 1.0) {
            throw new IllegalArgumentException("need 0 < initial <= max and multiplier >= 1");
        }
        this.initialMillis = initial.toMillis();
        this.maxMillis = max.toMillis();
        this.multiplier = multiplier;
    }

    /** Base (pre-jitter) delay after {@code failedAttempts} failures. */
    public Duration baseDelay(int failedAttempts) {
        double exponential = initialMillis * Math.pow(multiplier, Math.max(0, failedAttempts - 1));
        return Duration.ofMillis((long) Math.min(exponential, maxMillis));
    }

    public Duration delay(int failedAttempts, Duration retryAfter) {
        return delay(failedAttempts, retryAfter, ThreadLocalRandom.current().nextDouble());
    }

    /** @param random a value in [0, 1); passed in so tests are deterministic */
    public Duration delay(int failedAttempts, Duration retryAfter, double random) {
        long base = baseDelay(failedAttempts).toMillis();
        long millis = base / 2 + (long) (random * (base - base / 2));
        if (retryAfter != null && !retryAfter.isNegative()) {
            millis = Math.max(millis, Math.min(retryAfter.toMillis(), maxMillis));
        }
        return Duration.ofMillis(Math.max(1, millis));
    }
}
