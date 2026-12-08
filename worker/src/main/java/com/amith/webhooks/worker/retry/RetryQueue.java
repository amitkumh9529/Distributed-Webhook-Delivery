package com.amith.webhooks.worker.retry;

import com.amith.webhooks.common.model.DeliveryJob;
import com.amith.webhooks.common.queue.JobCodec;
import com.amith.webhooks.common.queue.RedisKeys;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;

/**
 * Redis Sorted Set backing store ({@code webhooks:retry}) for jobs waiting out backoff.
 * Scores are absolute due times in epoch milliseconds.
 */
@Component
public class RetryQueue {

    private static final Logger log = LoggerFactory.getLogger(RetryQueue.class);

    private static final RedisScript<List> CLAIM_DUE_SCRIPT =
            RedisScript.of(new ClassPathResource("scripts/claim-due-retries.lua"), List.class);

    private final StringRedisTemplate redis;
    private final Counter retriesScheduled;

    public RetryQueue(StringRedisTemplate redis, MeterRegistry registry) {
        this.redis = redis;
        this.retriesScheduled = Counter.builder("webhook.retries.scheduled")
                .description("Delivery attempts that failed and were scheduled for another try")
                .register(registry);
    }

    /**
     * Schedules {@code job} for {@code dueAt}. Never throws; returns {@code false} if Redis
     * failed so the caller leaves the job parked in {@code webhooks:processing} for recovery.
     */
    public boolean schedule(DeliveryJob job, Instant dueAt) {
        try {
            String json = JobCodec.toJson(job);
            double score = dueAt.toEpochMilli();
            Boolean newlyAdded = redis.opsForZSet().add(RedisKeys.RETRY, json, score);

            if (newlyAdded == null) {
                log.error("Could not schedule retry for event {} — Redis returned no result", job.eventId());
                return false;
            }
            // ZADD returns false when updating an existing member's score — still a valid schedule.
            if (!newlyAdded) {
                log.info("Retry for event {} attempt {} was already scheduled — due time updated to {}",
                        job.eventId(), job.attemptNumber(), dueAt);
                return true;
            }

            log.info("Scheduled event {} attempt {} of {} for retry at {} (in {}ms)",
                    job.eventId(), job.attemptNumber(), job.maxRetries(), dueAt,
                    Math.max(0, dueAt.toEpochMilli() - System.currentTimeMillis()));
            // Increment only after confirmed new ZADD so rescheduled duplicates and failures aren't over-counted.
            retriesScheduled.increment();
            return true;
        } catch (Exception e) {
            log.error("FAILED to schedule retry for event {} attempt {} — not removing from '{}': {}",
                    job.eventId(), job.attemptNumber(), RedisKeys.PROCESSING, e.toString());
            return false;
        }
    }

    /**
     * Atomically promotes up to {@code limit} due jobs back onto {@code webhooks:queue}.
     * Never throws; returns an empty list on Redis failure so the scheduler survives outages.
     */
    @SuppressWarnings("unchecked")
    public List<String> claimDue(Instant now, int limit) {
        try {
            List<String> moved = (List<String>) redis.execute(
                    CLAIM_DUE_SCRIPT,
                    List.of(RedisKeys.RETRY, RedisKeys.QUEUE),
                    Long.toString(now.toEpochMilli()),
                    Integer.toString(limit));
            return moved == null ? List.of() : moved;
        } catch (Exception e) {
            log.error("Could not claim due retries from '{}': {}", RedisKeys.RETRY, e.toString());
            return List.of();
        }
    }

    /** Current number of jobs waiting on backoff, or {@code -1} if Redis is unreachable. */
    public long size() {
        try {
            Long count = redis.opsForZSet().zCard(RedisKeys.RETRY);
            return count == null ? -1 : count;
        } catch (Exception e) {
            log.warn("Could not read size of '{}': {}", RedisKeys.RETRY, e.toString());
            return -1;
        }
    }
}
