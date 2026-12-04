package dev.khuzaima.webhooks.delivery;

import java.io.ByteArrayOutputStream;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;

/**
 * Keeps at most {@code maxBytes} of a response body (enough for an error message)
 * and stops reading after that. Receivers are untrusted: one that answers with a
 * gigabyte body must not be able to exhaust a worker's memory.
 */
final class CappedBodySubscriber implements HttpResponse.BodySubscriber<String> {

    private final int maxBytes;
    private final ByteArrayOutputStream kept;
    private final CompletableFuture<String> result = new CompletableFuture<>();
    private Flow.Subscription subscription;

    CappedBodySubscriber(int maxBytes) {
        this.maxBytes = maxBytes;
        this.kept = new ByteArrayOutputStream(Math.min(maxBytes, 1024));
    }

    @Override
    public CompletionStage<String> getBody() {
        return result;
    }

    @Override
    public void onSubscribe(Flow.Subscription subscription) {
        this.subscription = subscription;
        subscription.request(Long.MAX_VALUE);
    }

    @Override
    public void onNext(List<ByteBuffer> buffers) {
        for (ByteBuffer buffer : buffers) {
            int room = maxBytes - kept.size();
            int take = Math.min(room, buffer.remaining());
            if (take > 0) {
                byte[] chunk = new byte[take];
                buffer.get(chunk);
                kept.write(chunk, 0, take);
            }
        }
        if (kept.size() >= maxBytes) {
            subscription.cancel();
            result.complete(text());
        }
    }

    @Override
    public void onError(Throwable throwable) {
        result.completeExceptionally(throwable);
    }

    @Override
    public void onComplete() {
        result.complete(text());
    }

    private String text() {
        return kept.toString(StandardCharsets.UTF_8);
    }
}
