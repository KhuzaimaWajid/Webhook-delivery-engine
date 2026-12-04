package dev.khuzaima.webhooks.security;

/** A webhook URL that is malformed or points somewhere this service must not call. */
public class UnsafeUrlException extends RuntimeException {

    public UnsafeUrlException(String message) {
        super(message);
    }
}
