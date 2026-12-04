package dev.khuzaima.webhooks.delivery;

import dev.khuzaima.webhooks.config.AppProperties;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.HexFormat;
import java.util.concurrent.ThreadLocalRandom;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

/**
 * Starts the delivery worker after the application is up and stops it first on
 * shutdown (before the database pool closes), so in-flight deliveries can finish.
 * Turned off with app.worker.enabled=false for API-only instances.
 */
@Component
public class WorkerLifecycle implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(WorkerLifecycle.class);

    private final AppProperties properties;
    private final DeliveryQueue queue;
    private final DeliveryProcessor processor;
    private volatile DeliveryWorker worker;

    public WorkerLifecycle(AppProperties properties, DeliveryQueue queue, DeliveryProcessor processor) {
        this.properties = properties;
        this.queue = queue;
        this.processor = processor;
    }

    @Override
    public void start() {
        if (!properties.worker().enabled()) {
            log.info("app.worker.enabled=false: this instance serves the API only and sends no webhooks");
            return;
        }
        DeliveryWorker created = new DeliveryWorker(resolveWorkerId(properties.worker().id()), queue, processor, properties.worker());
        created.start();
        worker = created;
    }

    @Override
    public void stop() {
        DeliveryWorker current = worker;
        if (current != null) {
            current.stop();
        }
    }

    @Override
    public boolean isRunning() {
        DeliveryWorker current = worker;
        return current != null && current.isRunning();
    }

    /** Configured id, or "<hostname>-<random>" so restarts of the same container are told apart in the attempt log. */
    static String resolveWorkerId(String configured) {
        if (configured != null && !configured.isBlank()) {
            return configured.trim();
        }
        String host = System.getenv("HOSTNAME");
        if (host == null || host.isBlank()) {
            try {
                host = InetAddress.getLocalHost().getHostName();
            } catch (UnknownHostException e) {
                host = "worker";
            }
        }
        byte[] suffix = new byte[2];
        ThreadLocalRandom.current().nextBytes(suffix);
        return host + "-" + HexFormat.of().formatHex(suffix);
    }
}
