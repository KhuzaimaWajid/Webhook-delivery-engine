package dev.khuzaima.webhooks.config;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * All engine settings, bound from the {@code app.*} properties. Invalid combinations
 * fail at startup instead of misbehaving at runtime.
 */
@ConfigurationProperties(prefix = "app")
public record AppProperties(
        @DefaultValue Api api,
        @DefaultValue Security security,
        @DefaultValue Worker worker,
        @DefaultValue Delivery delivery,
        @DefaultValue CircuitBreaker circuitBreaker) {

    public AppProperties {
        Duration slowestAttempt = delivery.connectTimeout().plus(delivery.requestTimeout());
        if (worker.lease().compareTo(slowestAttempt.plusSeconds(1)) < 0) {
            throw new IllegalArgumentException("app.worker.lease (" + worker.lease()
                    + ") must be at least 1s longer than app.delivery.connect-timeout + request-timeout ("
                    + slowestAttempt + "), otherwise a slow but healthy delivery would be claimed again"
                    + " by another worker while it is still running");
        }
    }

    public record Api(
            String adminToken,
            @DefaultValue("262144") int maxPayloadBytes,
            @DefaultValue("24h") Duration secretRotationGrace) {

        public Api {
            requirePositive("app.api.max-payload-bytes", maxPayloadBytes);
            requirePositive("app.api.secret-rotation-grace", secretRotationGrace);
        }

        public boolean adminEnabled() {
            return adminToken != null && !adminToken.isBlank();
        }
    }

    public record Security(@DefaultValue("false") boolean allowPrivateNetworks) {
    }

    public record Worker(
            @DefaultValue("true") boolean enabled,
            String id,
            @DefaultValue("50") int batchSize,
            @DefaultValue("64") int maxConcurrency,
            @DefaultValue("250ms") Duration idlePollInterval,
            @DefaultValue("30s") Duration lease,
            @DefaultValue("20s") Duration shutdownGrace) {

        public Worker {
            requirePositive("app.worker.batch-size", batchSize);
            requirePositive("app.worker.max-concurrency", maxConcurrency);
            requirePositive("app.worker.idle-poll-interval", idlePollInterval);
            requirePositive("app.worker.lease", lease);
            requirePositive("app.worker.shutdown-grace", shutdownGrace);
        }
    }

    public record Delivery(
            @DefaultValue("3s") Duration connectTimeout,
            @DefaultValue("10s") Duration requestTimeout,
            @DefaultValue("15") int maxAttempts,
            @DefaultValue("1s") Duration backoffInitial,
            @DefaultValue("1h") Duration backoffMax,
            @DefaultValue("2.0") double backoffMultiplier,
            @DefaultValue("20") int perEndpointBatch,
            @DefaultValue("50") int maxInFlightPerEndpoint,
            @DefaultValue("1024") int maxResponseBytes) {

        public Delivery {
            requirePositive("app.delivery.connect-timeout", connectTimeout);
            requirePositive("app.delivery.request-timeout", requestTimeout);
            requirePositive("app.delivery.max-attempts", maxAttempts);
            requirePositive("app.delivery.backoff-initial", backoffInitial);
            requirePositive("app.delivery.per-endpoint-batch", perEndpointBatch);
            requirePositive("app.delivery.max-in-flight-per-endpoint", maxInFlightPerEndpoint);
            requirePositive("app.delivery.max-response-bytes", maxResponseBytes);
            if (backoffMax.compareTo(backoffInitial) < 0) {
                throw new IllegalArgumentException("app.delivery.backoff-max must be >= backoff-initial");
            }
            if (backoffMultiplier < 1.0) {
                throw new IllegalArgumentException("app.delivery.backoff-multiplier must be >= 1.0");
            }
        }
    }

    public record CircuitBreaker(
            @DefaultValue("5") int failureThreshold,
            @DefaultValue("30s") Duration cooldown,
            @DefaultValue("10m") Duration maxCooldown) {

        public CircuitBreaker {
            requirePositive("app.circuit-breaker.failure-threshold", failureThreshold);
            requirePositive("app.circuit-breaker.cooldown", cooldown);
            if (maxCooldown.compareTo(cooldown) < 0) {
                throw new IllegalArgumentException("app.circuit-breaker.max-cooldown must be >= cooldown");
            }
        }
    }

    private static void requirePositive(String name, int value) {
        if (value <= 0) {
            throw new IllegalArgumentException(name + " must be > 0 but was " + value);
        }
    }

    private static void requirePositive(String name, Duration value) {
        if (value.isNegative() || value.isZero()) {
            throw new IllegalArgumentException(name + " must be > 0 but was " + value);
        }
    }
}
