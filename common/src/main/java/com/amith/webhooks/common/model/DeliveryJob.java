package com.amith.webhooks.common.model;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.Instant;
import java.util.Objects;

/**
 * Internal unit of work queued in Redis: an {@link Event} plus delivery retry state.
 *
 * <p>{@code maxRetries} and {@code enqueuedAt} are stamped once at enqueue time so config
 * reloads do not retroactively alter in-flight jobs and queue-wait metrics stay accurate
 * across retries.
 */
public record DeliveryJob(

        @JsonProperty("event_id")
        String eventId,

        @JsonProperty("subscriber_url")
        String subscriberUrl,

        @JsonProperty("payload")
        String payload,

        @JsonProperty("attempt_number")
        int attemptNumber,

        @JsonProperty("max_retries")
        int maxRetries,

        @JsonProperty("enqueued_at")
        Instant enqueuedAt
) {

    /** Enforces type invariants on every construction path, including Jackson deserialization. */
    public DeliveryJob {
        Objects.requireNonNull(eventId, "eventId");
        Objects.requireNonNull(subscriberUrl, "subscriberUrl");
        Objects.requireNonNull(payload, "payload");
        Objects.requireNonNull(enqueuedAt, "enqueuedAt");
        if (attemptNumber < 1) {
            throw new IllegalArgumentException("attemptNumber must be >= 1, was " + attemptNumber);
        }
        if (maxRetries < 0) {
            throw new IllegalArgumentException("maxRetries must be >= 0, was " + maxRetries);
        }
    }

    /** Creates the initial attempt (attempt 1) for a newly accepted {@link Event}. */
    public static DeliveryJob firstAttempt(Event event, int maxRetries) {
        return new DeliveryJob(
                event.eventId(),
                event.subscriberUrl(),
                event.payload(),
                1,
                maxRetries,
                Instant.now()
        );
    }

    /** Returns an immutable copy advanced to the next attempt, preserving {@code enqueuedAt}. */
    public DeliveryJob nextAttempt() {
        return new DeliveryJob(
                eventId,
                subscriberUrl,
                payload,
                attemptNumber + 1,
                maxRetries,
                enqueuedAt
        );
    }

    /**
     * Whether another retry is permitted after the current attempt fails.
     * With {@code maxRetries = 5}, attempts 1..5 retry and attempt 6 exhausts the budget.
     */
    public boolean hasRetriesLeft() {
        return attemptNumber <= maxRetries;
    }
}
