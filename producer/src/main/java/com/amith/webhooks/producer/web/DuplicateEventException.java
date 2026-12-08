package com.amith.webhooks.producer.web;

/**
 * Raised when {@code POST /events} receives an {@code event_id} already seen within the
 * configured idempotency TTL window.
 */
public class DuplicateEventException extends RuntimeException {

    private final String eventId;

    public DuplicateEventException(String eventId) {
        super("Duplicate event_id: " + eventId);
        this.eventId = eventId;
    }

    public String eventId() {
        return eventId;
    }
}
