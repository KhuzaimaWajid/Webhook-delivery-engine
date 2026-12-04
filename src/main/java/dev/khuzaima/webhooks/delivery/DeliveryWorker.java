package dev.khuzaima.webhooks.delivery;

import dev.khuzaima.webhooks.config.AppProperties;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The delivery loop of one worker process: claim a batch of due deliveries, send
 * each on its own virtual thread, repeat. A semaphore caps how many deliveries are
 * in flight, and the worker never claims more than it has free slots for, so no
 * claimed row sits waiting in memory while its lease runs down.
 *
 * Several copies of this process can run against the same database; SKIP LOCKED
 * keeps them from taking the same rows.
 */
public final class DeliveryWorker {

    private static final Logger log = LoggerFactory.getLogger(DeliveryWorker.class);
    private static final long MAX_ERROR_BACKOFF_MILLIS = 10_000;

    private final String workerId;
    private final DeliveryQueue queue;
    private final DeliveryProcessor processor;
    private final AppProperties.Worker settings;
    private final Semaphore slots;
    private final ExecutorService executor;

    private volatile boolean running;
    private Thread loopThread;

    public DeliveryWorker(String workerId, DeliveryQueue queue, DeliveryProcessor processor, AppProperties.Worker settings) {
        this.workerId = workerId;
        this.queue = queue;
        this.processor = processor;
        this.settings = settings;
        this.slots = new Semaphore(settings.maxConcurrency());
        this.executor = Executors.newThreadPerTaskExecutor(Thread.ofVirtual().name("delivery-" + workerId + "-", 0).factory());
    }

    public String workerId() {
        return workerId;
    }

    public boolean isRunning() {
        return running;
    }

    public synchronized void start() {
        if (running) {
            return;
        }
        running = true;
        loopThread = Thread.ofPlatform().name("delivery-loop-" + workerId).start(this::runLoop);
        log.info("Delivery worker {} started (up to {} concurrent deliveries)", workerId, settings.maxConcurrency());
    }

    /**
     * Stops claiming, then waits up to the shutdown grace period for deliveries in
     * flight. Anything still unfinished is not lost: its lease expires and another
     * worker sends it.
     */
    public void stop() {
        Thread loop;
        synchronized (this) {
            if (!running) {
                return;
            }
            running = false;
            loop = loopThread;
        }
        long graceMillis = settings.shutdownGrace().toMillis();
        try {
            loop.interrupt();
            loop.join(graceMillis);
            executor.shutdown();
            if (!executor.awaitTermination(graceMillis, TimeUnit.MILLISECONDS)) {
                log.warn("Worker {}: deliveries still running after {} ms; their leases will expire and others will retry them",
                        workerId, graceMillis);
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
        log.info("Delivery worker {} stopped", workerId);
    }

    /** Claims one batch and processes it on the calling thread. Used by tests and tools. */
    public int runOnce() {
        List<ClaimedDelivery> batch = queue.claim(workerId, settings.batchSize());
        for (ClaimedDelivery delivery : batch) {
            processor.process(delivery, workerId);
        }
        return batch.size();
    }

    private void runLoop() {
        long errorBackoffMillis = 0;
        while (running) {
            try {
                int claimed = dispatchBatch();
                errorBackoffMillis = 0;
                if (claimed == 0) {
                    Thread.sleep(idleDelayMillis());
                }
            } catch (InterruptedException e) {
                if (!running) {
                    return;
                }
            } catch (RuntimeException e) {
                errorBackoffMillis = errorBackoffMillis == 0 ? 500 : Math.min(errorBackoffMillis * 2, MAX_ERROR_BACKOFF_MILLIS);
                log.warn("Worker {} could not claim deliveries ({}); retrying in {} ms", workerId, e.toString(), errorBackoffMillis);
                try {
                    Thread.sleep(errorBackoffMillis);
                } catch (InterruptedException interrupted) {
                    if (!running) {
                        return;
                    }
                }
            }
        }
    }

    /** Waits for at least one free slot, claims at most as many rows as there are free slots, and hands them out. */
    private int dispatchBatch() throws InterruptedException {
        slots.acquire();
        int permits = 1 + slots.drainPermits();
        int wanted = Math.min(permits, settings.batchSize());
        List<ClaimedDelivery> batch;
        try {
            batch = queue.claim(workerId, wanted);
        } catch (RuntimeException e) {
            slots.release(permits);
            throw e;
        }
        if (permits > batch.size()) {
            slots.release(permits - batch.size());
        }
        for (ClaimedDelivery delivery : batch) {
            executor.execute(() -> {
                try {
                    processor.process(delivery, workerId);
                } catch (RuntimeException e) {
                    log.error("Delivery {} hit an unexpected error; it will be retried when its lease expires",
                            delivery.deliveryId(), e);
                } finally {
                    slots.release();
                }
            });
        }
        return batch.size();
    }

    private long idleDelayMillis() {
        long base = settings.idlePollInterval().toMillis();
        return Math.max(1, (long) (base * (0.8 + 0.4 * ThreadLocalRandom.current().nextDouble())));
    }
}
