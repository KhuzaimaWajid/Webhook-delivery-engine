package dev.khuzaima.webhooks.signing;

/** A webhook whose signature or timestamp does not check out. */
public class WebhookVerificationException extends RuntimeException {

    public WebhookVerificationException(String message) {
        super(message);
    }
}
