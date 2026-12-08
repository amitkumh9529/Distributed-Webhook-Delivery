package com.amith.webhooks.common.model;

/**
 * Enumerates the three distinct reasons a job reaches the dead-letter queue so operators
 * can count, alert on, and triage failures without parsing free text.
 */
public enum DlqReason {

    /** Subscriber answered with a deterministic rejection (e.g., 400, 401, 403, 404, 3xx). */
    NON_RETRIABLE_RESPONSE,

    /** Transient failure persisted across all attempts up to {@code maxRetries}. */
    RETRIES_EXHAUSTED,

    /** Raw queue message could not be deserialized as a {@link DeliveryJob} (poison pill). */
    UNPARSEABLE
}
