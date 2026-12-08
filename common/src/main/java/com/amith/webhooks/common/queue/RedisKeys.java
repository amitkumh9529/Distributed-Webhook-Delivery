package com.amith.webhooks.common.queue;

/**
 * Single source of truth for every Redis key used across producer and worker.
 */
public final class RedisKeys {

    private RedisKeys() {
    }

    public static final String NAMESPACE = "webhooks:";

    /** FIFO work queue: producer LPUSHes left, worker BRPOPLPUSHes right. */
    public static final String QUEUE = NAMESPACE + "queue";

    /** In-flight holding list: source of truth for jobs currently being delivered. */
    public static final String PROCESSING = NAMESPACE + "processing";

    /** Sorted set mapping raw job JSON -> pickup epoch milliseconds for recovery sweeps. */
    public static final String INFLIGHT = NAMESPACE + "inflight";

    /** Sorted set mapping retry job JSON -> due epoch milliseconds. */
    public static final String RETRY = NAMESPACE + "retry";

    /** Dead-letter list holding serialized {@code DlqEntry} records. */
    public static final String DLQ = NAMESPACE + "dlq";

    /** Prefix for optional front-door duplicate-suppression keys. */
    public static final String SEEN_EVENT_PREFIX = NAMESPACE + "seen:";

    /** Builds the per-event deduplication key, e.g. {@code webhooks:seen:<uuid>}. */
    public static String seenEvent(String eventId) {
        return SEEN_EVENT_PREFIX + eventId;
    }
}
