package dev.khuzaima.webhooks.endpoint;

/**
 * Event type names, e.g. "order.paid". Letters, digits and . _ : - only. Commas are
 * excluded on purpose: the database layer stores type lists comma-joined.
 */
public final class EventTypes {

    public static final String PATTERN = "^[A-Za-z0-9_.:-]+$";
    public static final String PATTERN_MESSAGE = "may only contain letters, digits and . _ : -";

    private EventTypes() {
    }
}
