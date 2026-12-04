package dev.khuzaima.webhooks.delivery;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import org.springframework.stereotype.Component;

/** Delivery metrics, exposed at /actuator/prometheus. */
@Component
public class DeliveryMetrics {

    private final Counter succeeded;
    private final Counter failed;
    private final Counter deadLettered;
    private final Counter leaseRecovered;
    private final Timer latency;

    public DeliveryMetrics(MeterRegistry registry) {
        this.succeeded = Counter.builder("webhook.delivery.attempts").tag("outcome", "success")
                .description("HTTP attempts by outcome").register(registry);
        this.failed = Counter.builder("webhook.delivery.attempts").tag("outcome", "failure")
                .description("HTTP attempts by outcome").register(registry);
        this.deadLettered = Counter.builder("webhook.delivery.dead_lettered")
                .description("Deliveries that used up their attempts").register(registry);
        this.leaseRecovered = Counter.builder("webhook.delivery.lease_recovered")
                .description("Deliveries taken over after a worker crashed or stalled").register(registry);
        this.latency = Timer.builder("webhook.delivery.latency")
                .description("Time from sending a webhook to its response").register(registry);
    }

    public void attempt(SendResult result) {
        (result.success() ? succeeded : failed).increment();
        latency.record(Duration.ofMillis(result.latencyMs()));
    }

    public void deadLettered() {
        deadLettered.increment();
    }

    public void leaseRecovered() {
        leaseRecovered.increment();
    }
}
