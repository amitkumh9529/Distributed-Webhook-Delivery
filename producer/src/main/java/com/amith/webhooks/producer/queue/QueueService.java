package com.amith.webhooks.producer.queue;

import com.amith.webhooks.common.model.DeliveryJob;
import com.amith.webhooks.common.model.Event;
import com.amith.webhooks.common.queue.JobCodec;
import com.amith.webhooks.common.queue.RedisKeys;
import com.amith.webhooks.producer.web.DuplicateEventException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;

/**
 * Enforces front-door idempotency via {@code SET NX EX} on {@code webhooks:seen:<event_id>},
 * wraps accepted {@link Event}s into {@link DeliveryJob}s, and pushes them onto Redis.
 */
@Service
public class QueueService {

    private static final Logger log = LoggerFactory.getLogger(QueueService.class);

    private final StringRedisTemplate redis;
    private final int maxRetries;
    private final Duration idempotencyTtl;

    public QueueService(StringRedisTemplate redis,
                        @Value("${webhook.delivery.max-retries:5}") int maxRetries,
                        @Value("${webhook.idempotency.ttl:24h}") Duration idempotencyTtl) {
        this.redis = redis;
        this.maxRetries = maxRetries;
        this.idempotencyTtl = idempotencyTtl;
    }

    /**
     * Atomically claims {@code event_id} in Redis, then pushes attempt 1 onto {@link RedisKeys#QUEUE}.
     * Rolls back the claim on enqueue failure so a caller retrying a 500 is not blocked.
     */
    public DeliveryJob enqueue(Event event) {
        String seenKey = RedisKeys.seenEvent(event.eventId());
        Boolean firstSeen = redis.opsForValue().setIfAbsent(seenKey, "1", idempotencyTtl);
        if (Boolean.FALSE.equals(firstSeen)) {
            throw new DuplicateEventException(event.eventId());
        }

        DeliveryJob job = DeliveryJob.firstAttempt(event, maxRetries);
        String json = JobCodec.toJson(job);
        try {
            redis.opsForList().leftPush(RedisKeys.QUEUE, json);
        } catch (RuntimeException e) {
            // Best-effort cleanup so a transient Redis failure doesn't lock out a legitimate retry.
            try {
                redis.delete(seenKey);
            } catch (RuntimeException ignored) {
                log.warn("Failed to roll back idempotency key {} after enqueue error", seenKey);
            }
            throw e;
        }

        log.info("Enqueued event {} (attempt {} of {})",
                job.eventId(), job.attemptNumber(), job.maxRetries());
        return job;
    }
}
