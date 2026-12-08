package com.amith.webhooks.worker.dlq;

import com.amith.webhooks.common.model.DeliveryJob;
import com.amith.webhooks.common.model.DlqEntry;
import com.amith.webhooks.common.model.DlqReason;
import com.amith.webhooks.common.queue.JobCodec;
import com.amith.webhooks.common.queue.RedisKeys;
import com.amith.webhooks.worker.delivery.DeliveryResult;
import com.amith.webhooks.worker.queue.InFlightIndex;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Instant;

/**
 * Durable dead-letter queue writer ({@code webhooks:dlq}).
 *
 * <p>Always records the {@link DlqEntry} first and removes the job from {@code webhooks:processing}
 * second, so a crash in between never drops a failed event.
 */
@Component
public class DeadLetterQueue {

    private static final Logger log = LoggerFactory.getLogger(DeadLetterQueue.class);

    private final StringRedisTemplate redis;
    private final InFlightIndex inFlight;
    private final Counter.Builder deadLetteredCounter;
    private final MeterRegistry registry;

    public DeadLetterQueue(StringRedisTemplate redis, InFlightIndex inFlight, MeterRegistry registry) {
        this.redis = redis;
        this.inFlight = inFlight;
        this.registry = registry;
        this.deadLetteredCounter = Counter.builder("webhook.dlq.entries")
                .description("Jobs permanently given up on, by reason");
    }

    /** Dead-letters a parsed job that failed permanently or exhausted its retry budget. */
    public boolean deadLetter(String originalJson, DeliveryJob job, DlqReason reason,
                              DeliveryResult lastResult) {
        DlqEntry entry = DlqEntry.forFailedJob(
                job,
                originalJson,
                reason,
                lastResult.statusCode(),
                lastResult.failureReason(),
                Instant.now());

        if (!record(entry, job.eventId())) {
            return false;
        }

        log.warn("DEAD-LETTERED event {} after {} attempt(s): {} (last: {})",
                job.eventId(), job.attemptNumber(), reason, lastResult.describe());
        // Counted after confirmed DLQ write, tagged by bounded DlqReason enum.
        countDeadLetter(reason.name());

        release(originalJson, job.eventId());
        return true;
    }

    /**
     * Dead-letters a poison-pill message immediately without logging raw unvalidated bytes.
     */
    public boolean deadLetterUnparseable(String rawMessage, String failureReason) {
        DlqEntry entry = DlqEntry.forUnparseableMessage(rawMessage, failureReason, Instant.now());

        if (!record(entry, "<unparseable>")) {
            return false;
        }

        // Log length + exception type only — never raw content that could contain PII.
        log.warn("DEAD-LETTERED an unparseable message ({} chars): {}",
                rawMessage.length(), failureReason);
        countDeadLetter(DlqReason.UNPARSEABLE.name());

        release(rawMessage, "<unparseable>");
        return true;
    }

    private void countDeadLetter(String reason) {
        deadLetteredCounter.tag("reason", reason).register(registry).increment();
    }

    /** Current dead-letter queue depth, or {@code -1} if Redis is unreachable. */
    public long size() {
        try {
            Long count = redis.opsForList().size(RedisKeys.DLQ);
            return count == null ? -1 : count;
        } catch (Exception e) {
            log.warn("Could not read size of '{}': {}", RedisKeys.DLQ, e.toString());
            return -1;
        }
    }

    private boolean record(DlqEntry entry, String eventIdForLog) {
        try {
            String json = JobCodec.toJson(entry);
            Long length = redis.opsForList().leftPush(RedisKeys.DLQ, json);
            if (length == null) {
                log.error("Could not dead-letter event {} — Redis returned no result. Job left in '{}'.",
                        eventIdForLog, RedisKeys.PROCESSING);
                return false;
            }
            return true;
        } catch (Exception e) {
            log.error("FAILED to dead-letter event {} — job left in '{}' for recovery sweep: {}",
                    eventIdForLog, RedisKeys.PROCESSING, e.toString());
            return false;
        }
    }

    private void release(String originalJson, String eventIdForLog) {
        try {
            Long removed = redis.opsForList().remove(RedisKeys.PROCESSING, 1, originalJson);
            if (removed != null && removed == 1) {
                inFlight.forget(originalJson);
                log.info("Released event {} from '{}' — moved to '{}'",
                        eventIdForLog, RedisKeys.PROCESSING, RedisKeys.DLQ);
                return;
            }
            log.error("Dead-lettered event {} but failed to remove from '{}' (LREM removed {}).",
                    eventIdForLog, RedisKeys.PROCESSING, removed);
        } catch (Exception e) {
            log.error("Dead-lettered event {} but could not remove from '{}': {}",
                    eventIdForLog, RedisKeys.PROCESSING, e.toString());
        }
    }
}
