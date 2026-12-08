package com.amith.webhooks.common.model;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.Instant;
import java.util.Objects;

/**
 * Self-contained dead-letter queue record stored in {@code webhooks:dlq}.
 *
 * <p>Retains {@code originalJob} (the exact raw string popped from Redis) so operators can
 * inspect poison pills and replay failed deliveries without re-serializing or joining Postgres.
 */
public record DlqEntry(

        @JsonProperty("event_id")
        String eventId,

        @JsonProperty("subscriber_url")
        String subscriberUrl,

        @JsonProperty("attempts_made")
        int attemptsMade,

        @JsonProperty("reason")
        DlqReason reason,

        @JsonProperty("last_status_code")
        Integer lastStatusCode,

        @JsonProperty("last_failure_reason")
        String lastFailureReason,

        @JsonProperty("dead_lettered_at")
        Instant deadLetteredAt,

        @JsonProperty("original_job")
        String originalJob
) {

    public DlqEntry {
        Objects.requireNonNull(reason, "reason is required");
        Objects.requireNonNull(deadLetteredAt, "deadLetteredAt is required");
        if (originalJob == null || originalJob.isBlank()) {
            throw new IllegalArgumentException(
                    "originalJob is required — a dead letter that cannot be replayed is not a dead letter");
        }
        if (attemptsMade < 0) {
            throw new IllegalArgumentException("attemptsMade must be >= 0, was " + attemptsMade);
        }
    }

    /** Builds a DLQ entry for a parsed job that failed permanently or exhausted retries. */
    public static DlqEntry forFailedJob(DeliveryJob job,
                                        String originalJob,
                                        DlqReason reason,
                                        Integer lastStatusCode,
                                        String lastFailureReason,
                                        Instant deadLetteredAt) {
        return new DlqEntry(
                job.eventId(),
                job.subscriberUrl(),
                job.attemptNumber(),
                reason,
                lastStatusCode,
                lastFailureReason,
                deadLetteredAt,
                originalJob
        );
    }

    /** Builds a DLQ entry for an unreadable poison-pill message off the queue. */
    public static DlqEntry forUnparseableMessage(String rawMessage,
                                                 String failureReason,
                                                 Instant deadLetteredAt) {
        return new DlqEntry(
                null,
                null,
                0,
                DlqReason.UNPARSEABLE,
                null,
                failureReason,
                deadLetteredAt,
                rawMessage
        );
    }

    /**
     * Whether this entry can be re-pushed to the work queue.
     * {@code @JsonIgnore} prevents Jackson from serializing this derived getter into Redis JSON.
     */
    @JsonIgnore
    public boolean isReplayable() {
        return reason != DlqReason.UNPARSEABLE;
    }
}
