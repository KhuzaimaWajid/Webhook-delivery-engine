package dev.khuzaima.webhooks.delivery;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.khuzaima.webhooks.config.AppProperties;
import dev.khuzaima.webhooks.signing.WebhookSigner;
import java.time.Clock;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Sends one leased delivery and records the result.
 *
 * Delivery is at-least-once, on purpose. A worker can crash after the receiver got
 * the request but before the result is saved; the row is then sent again after
 * its lease expires. No design can rule that out, so instead every request carries
 * the same webhook-id on every attempt and receivers ignore ids they have seen.
 */
@Component
public class DeliveryProcessor {

    private static final Logger log = LoggerFactory.getLogger(DeliveryProcessor.class);

    private final DeliveryQueue queue;
    private final WebhookSender sender;
    private final Backoff backoff;
    private final ObjectMapper objectMapper;
    private final Clock clock;
    private final DeliveryMetrics metrics;
    private final int maxAttempts;

    public DeliveryProcessor(DeliveryQueue queue, WebhookSender sender, Backoff backoff, ObjectMapper objectMapper,
                             Clock clock, DeliveryMetrics metrics, AppProperties properties) {
        this.queue = queue;
        this.sender = sender;
        this.backoff = backoff;
        this.objectMapper = objectMapper;
        this.clock = clock;
        this.metrics = metrics;
        this.maxAttempts = properties.delivery().maxAttempts();
    }

    public void process(ClaimedDelivery delivery, String workerId) {
        if (delivery.recovered()) {
            metrics.leaseRecovered();
            log.info("Delivery {} recovered after its previous worker's lease expired (attempt {})",
                    delivery.deliveryId(), delivery.attempt());
        }
        if (delivery.attempt() > maxAttempts) {
            if (queue.deadLetterUnsent(delivery, workerId,
                    "not sent again: all " + maxAttempts + " attempts were used (the last worker stopped before reporting)")) {
                metrics.deadLettered();
            }
            return;
        }

        byte[] body = WebhookPayloads.envelope(objectMapper, delivery);
        String messageId = delivery.eventId().toString();
        long timestamp = clock.instant().getEpochSecond();
        Map<String, String> headers = Map.of(
                WebhookSigner.ID_HEADER, messageId,
                WebhookSigner.TIMESTAMP_HEADER, Long.toString(timestamp),
                WebhookSigner.SIGNATURE_HEADER,
                WebhookSigner.signatureHeader(delivery.signingSecrets(), messageId, timestamp, body));

        SendResult result = sender.send(delivery.url(), headers, body);
        metrics.attempt(result);

        if (result.success()) {
            if (!queue.recordSuccess(delivery, workerId, result)) {
                log.warn("Delivery {} succeeded but its lease had already passed to another worker", delivery.deliveryId());
            }
            return;
        }
        Duration retryIn = backoff.delay(delivery.attempt(), result.retryAfter());
        Optional<String> status = queue.recordFailure(delivery, workerId, result, retryIn);
        if (status.isEmpty()) {
            log.warn("Delivery {} failed and its lease had already passed to another worker", delivery.deliveryId());
        } else if ("DEAD".equals(status.get())) {
            metrics.deadLettered();
            log.warn("Delivery {} to {} dead-lettered after {} attempts: {}",
                    delivery.deliveryId(), delivery.url(), delivery.attempt(), result.error());
        } else {
            log.debug("Delivery {} attempt {} failed ({}); retrying in {} ms",
                    delivery.deliveryId(), delivery.attempt(), result.error(), retryIn.toMillis());
        }
    }
}
