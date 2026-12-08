package com.amith.webhooks.worker.persistence;

import com.amith.webhooks.common.model.DeliveryJob;
import com.amith.webhooks.worker.delivery.DeliveryResult;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;

/**
 * JPA entity mapped to {@code delivery_attempts}.
 *
 * <p>Validated at startup against Flyway's {@code V1} table via {@code ddl-auto=validate}.
 * Deliberately excludes {@code payload} to enforce data minimization at the schema level.
 */
@Entity
@Table(name = "delivery_attempts")
public class DeliveryAttempt {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "event_id", nullable = false, length = 36)
    private String eventId;

    @Column(name = "attempt_number", nullable = false)
    private int attemptNumber;

    // Nullable so timeouts and connection errors are never mislabelled as HTTP 500.
    @Column(name = "status_code")
    private Integer statusCode;

    @Column(name = "success", nullable = false)
    private boolean success;

    @Column(name = "duration_ms", nullable = false)
    private long durationMs;

    @Column(name = "failure_reason", length = 255)
    private String failureReason;

    @Column(name = "attempted_at", nullable = false)
    private Instant attemptedAt;

    protected DeliveryAttempt() {
    }

    private DeliveryAttempt(String eventId, int attemptNumber, Integer statusCode, boolean success,
                            long durationMs, String failureReason, Instant attemptedAt) {
        this.eventId = eventId;
        this.attemptNumber = attemptNumber;
        this.statusCode = statusCode;
        this.success = success;
        this.durationMs = durationMs;
        this.failureReason = failureReason;
        this.attemptedAt = attemptedAt;
    }

    /** Single canonical mapping from job + delivery result to an audit log row. */
    public static DeliveryAttempt of(DeliveryJob job, DeliveryResult result) {
        return new DeliveryAttempt(
                job.eventId(),
                job.attemptNumber(),
                result.statusCode(),
                result.succeeded(),
                result.durationMs(),
                result.failureReason(),
                Instant.now());
    }

    public Long getId() {
        return id;
    }

    public String getEventId() {
        return eventId;
    }

    public int getAttemptNumber() {
        return attemptNumber;
    }

    public Integer getStatusCode() {
        return statusCode;
    }

    public boolean isSuccess() {
        return success;
    }

    public long getDurationMs() {
        return durationMs;
    }

    public String getFailureReason() {
        return failureReason;
    }

    public Instant getAttemptedAt() {
        return attemptedAt;
    }

    @Override
    public String toString() {
        return "DeliveryAttempt{id=" + id
                + ", eventId=" + eventId
                + ", attempt=" + attemptNumber
                + ", status=" + statusCode
                + ", success=" + success
                + ", durationMs=" + durationMs + '}';
    }
}
