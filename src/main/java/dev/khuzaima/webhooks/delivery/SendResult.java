package dev.khuzaima.webhooks.delivery;

import java.time.Duration;

/**
 * Outcome of one HTTP attempt.
 *
 * @param httpStatus null when no response arrived (timeout, refused connection, ...)
 * @param retryAfter the receiver's Retry-After hint on 429/503, or null
 */
public record SendResult(boolean success, Integer httpStatus, long latencyMs, String error, Duration retryAfter) {

    public static SendResult delivered(int httpStatus, long latencyMs) {
        return new SendResult(true, httpStatus, latencyMs, null, null);
    }

    public static SendResult failed(Integer httpStatus, long latencyMs, String error, Duration retryAfter) {
        return new SendResult(false, httpStatus, latencyMs, error, retryAfter);
    }
}
