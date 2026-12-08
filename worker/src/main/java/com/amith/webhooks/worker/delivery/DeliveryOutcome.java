package com.amith.webhooks.worker.delivery;

/**
 * Policy decision for a single delivery attempt, kept separate from {@link DeliveryResult}
 * (facts) and from attempt-count checks (owned by {@code JobPoller}).
 */
public enum DeliveryOutcome {

    /** Subscriber returned 2xx. Record, ack, done. */
    DELIVERED,

    /** Transient failure (timeout/network error, 5xx, 429, 408). Retry if budget remains. */
    RETRIABLE,

    /** Deterministic rejection (3xx or non-retriable 4xx). Dead-letter immediately. */
    PERMANENT
}
