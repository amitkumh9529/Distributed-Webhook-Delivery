package com.amith.webhooks.worker.queue;

import com.amith.webhooks.common.model.DeliveryJob;
import com.amith.webhooks.common.model.DlqReason;
import com.amith.webhooks.common.queue.JobCodec;
import com.amith.webhooks.common.queue.RedisKeys;
import com.amith.webhooks.worker.delivery.DeliveryClassifier;
import com.amith.webhooks.worker.delivery.DeliveryOutcome;
import com.amith.webhooks.worker.delivery.DeliveryResult;
import com.amith.webhooks.worker.delivery.WebhookSender;
import com.amith.webhooks.worker.dlq.DeadLetterQueue;
import com.amith.webhooks.worker.persistence.DeliveryAttempt;
import com.amith.webhooks.worker.persistence.DeliveryAttemptRepository;
import com.amith.webhooks.worker.retry.RetryBackoff;
import com.amith.webhooks.worker.retry.RetryQueue;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;

/**
 * Reliable-queue poll loop: atomically moves jobs from {@code webhooks:queue} to
 * {@code webhooks:processing}, stamps pickup time in {@code webhooks:inflight}, delivers,
 * persists audit rows before releasing, and routes failures to retry or dead-letter.
 */
@Component
public class JobPoller implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(JobPoller.class);

    // Must stay below spring.data.redis.timeout (10s) so idle blocking polls don't time out.
    private static final Duration BLOCK_TIMEOUT = Duration.ofSeconds(5);
    private static final Duration ERROR_BACKOFF = Duration.ofSeconds(2);

    private final StringRedisTemplate redis;
    private final WebhookSender sender;
    private final DeliveryAttemptRepository attempts;
    private final RetryQueue retryQueue;
    private final DeadLetterQueue deadLetters;
    private final InFlightIndex inFlight;

    private volatile boolean running = false;
    private Thread pollThread;

    public JobPoller(StringRedisTemplate redis,
                     WebhookSender sender,
                     DeliveryAttemptRepository attempts,
                     RetryQueue retryQueue,
                     DeadLetterQueue deadLetters,
                     InFlightIndex inFlight) {
        this.redis = redis;
        this.sender = sender;
        this.attempts = attempts;
        this.retryQueue = retryQueue;
        this.deadLetters = deadLetters;
        this.inFlight = inFlight;
    }

    /**
     * Stops before LettuceConnectionFactory (phase 0) so in-flight acks never hit a closed
     * Redis connection during graceful shutdown.
     */
    @Override
    public int getPhase() {
        return Integer.MAX_VALUE - 1;
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    /** Reports JVM thread liveness (unlike {@link #isRunning()}, detects fatal {@link Error}s). */
    public boolean isPollThreadAlive() {
        return pollThread != null && pollThread.isAlive();
    }

    @Override
    public void start() {
        String pong = redis.execute((RedisCallback<String>) connection -> connection.ping());
        log.info("Redis reachable (PING -> {}). Starting poll loop on '{}'.", pong, RedisKeys.QUEUE);

        running = true;
        pollThread = new Thread(this::pollForever, "webhook-poller");
        pollThread.setDaemon(false);
        pollThread.start();
    }

    private void pollForever() {
        log.info("Poll loop started.");
        while (running) {
            try {
                String json = redis.opsForList()
                        .rightPopAndLeftPush(RedisKeys.QUEUE, RedisKeys.PROCESSING, BLOCK_TIMEOUT);
                if (json == null) {
                    continue;
                }
                // Stamp pickup time as a failsafe; if this fails, RecoverySweep adopts the orphan.
                inFlight.record(json);
                handle(json);
            } catch (Exception e) {
                log.error("Poll loop error, retrying in {}s: {}", ERROR_BACKOFF.toSeconds(), e.toString());
                sleepQuietly(ERROR_BACKOFF);
            }
        }
        log.info("Poll loop stopped.");
    }

    // Package-private so JobPollerTest can verify ordering invariants deterministically.
    void handle(String json) {
        DeliveryJob job;
        try {
            job = JobCodec.fromJson(json);
        } catch (IllegalArgumentException e) {
            deadLetters.deadLetterUnparseable(json, describeParseFailure(e));
            return;
        }

        log.info("Picked up event {} (attempt {} of {}) for {}",
                job.eventId(), job.attemptNumber(), job.maxRetries(), job.subscriberUrl());

        DeliveryResult result = sender.send(job);

        // Durable Postgres write before any release from webhooks:processing.
        if (!record(job, result)) {
            return;
        }

        if (result.succeeded()) {
            log.info("Delivered event {} -> {}", job.eventId(), result.describe());
            ack(json, job.eventId());
        } else {
            handleFailure(json, job, result);
        }
    }

    private void handleFailure(String json, DeliveryJob job, DeliveryResult result) {
        DeliveryOutcome outcome = DeliveryClassifier.classify(result);

        if (outcome == DeliveryOutcome.PERMANENT) {
            deadLetters.deadLetter(json, job, DlqReason.NON_RETRIABLE_RESPONSE, result);
            return;
        }

        if (!job.hasRetriesLeft()) {
            deadLetters.deadLetter(json, job, DlqReason.RETRIES_EXHAUSTED, result);
            return;
        }

        // Compute backoff from the attempt that just failed BEFORE incrementing.
        Duration wait = RetryBackoff.nextDelay(job.attemptNumber());
        DeliveryJob next = job.nextAttempt();
        Instant dueAt = Instant.now().plus(wait);

        // Schedule next attempt first; leave job in processing if Redis fails.
        if (!retryQueue.schedule(next, dueAt)) {
            log.error("Could not schedule retry for event {} — job left in '{}' for recovery sweep.",
                    job.eventId(), RedisKeys.PROCESSING);
            return;
        }

        Long removed = redis.opsForList().remove(RedisKeys.PROCESSING, 1, json);
        if (removed != null && removed == 1) {
            inFlight.forget(json);
        }
        if (removed == null || removed == 0) {
            log.error("Scheduled retry for event {} but failed to remove from '{}' (LREM removed {}).",
                    job.eventId(), RedisKeys.PROCESSING, removed);
            return;
        }

        log.warn("RETRIABLE failure for event {} -> {}. Attempt {} of {} scheduled for {} (in {}ms).",
                job.eventId(), result.describe(), next.attemptNumber(), next.maxRetries(),
                dueAt, wait.toMillis());
    }

    private boolean record(DeliveryJob job, DeliveryResult result) {
        try {
            DeliveryAttempt saved = attempts.save(DeliveryAttempt.of(job, result));
            log.info("Recorded attempt {} for event {} (id={}, {})",
                    job.attemptNumber(), job.eventId(), saved.getId(), result.describe());
            return true;
        } catch (Exception e) {
            log.error("FAILED to record attempt {} for event {} — not acking, job stays in '{}': {}",
                    job.attemptNumber(), job.eventId(), RedisKeys.PROCESSING, e.toString());
            return false;
        }
    }

    private void ack(String json, String eventId) {
        Long removed = redis.opsForList().remove(RedisKeys.PROCESSING, 1, json);
        if (removed != null && removed == 1) {
            inFlight.forget(json);
            log.info("Acked event {} — removed from '{}'", eventId, RedisKeys.PROCESSING);
            return;
        }
        log.error("ACK FAILED for event {} — LREM removed {} entries from '{}'.",
                eventId, removed, RedisKeys.PROCESSING);
    }

    @Override
    public void stop() {
        log.info("Shutdown requested — stopping poll loop.");
        running = false;
        if (pollThread != null) {
            try {
                pollThread.join(BLOCK_TIMEOUT.plusSeconds(2).toMillis());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log.warn("Interrupted while waiting for the poll loop to finish.");
            }
        }
    }

    // Never include Jackson's e.getMessage() because it quotes raw unvalidated input.
    private String describeParseFailure(Exception e) {
        Throwable cause = e.getCause();
        return cause != null
                ? "could not be parsed as a job (" + cause.getClass().getSimpleName() + ")"
                : "could not be parsed as a job (" + e.getClass().getSimpleName() + ")";
    }

    private void sleepQuietly(Duration duration) {
        try {
            Thread.sleep(duration.toMillis());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            running = false;
        }
    }
}
