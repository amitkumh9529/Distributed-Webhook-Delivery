package com.amith.webhooks.worker.metrics;

import com.amith.webhooks.common.queue.RedisKeys;
import com.amith.webhooks.worker.dlq.DeadLetterQueue;
import com.amith.webhooks.worker.retry.RetryQueue;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.util.function.ToDoubleFunction;

/**
 * Exposes all four Redis queue depths as Prometheus gauges.
 *
 * <p>Because every worker replica observes the same shared Redis state, dashboards must
 * aggregate these gauges with {@code max()} rather than {@code sum()}. Returns {@code -1}
 * on Redis failure instead of throwing (which would break the entire scrape) or reporting
 * {@code 0} (which would look like an empty queue).
 */
@Component
public class QueueDepthMetrics {

    private static final Logger log = LoggerFactory.getLogger(QueueDepthMetrics.class);
    private static final double UNREADABLE = -1;

    private final StringRedisTemplate redis;

    public QueueDepthMetrics(StringRedisTemplate redis,
                             RetryQueue retryQueue,
                             DeadLetterQueue deadLetters,
                             MeterRegistry registry) {
        this.redis = redis;

        register(registry, "webhook.queue.depth",
                "Jobs waiting to be picked up by a worker",
                r -> listLength(RedisKeys.QUEUE));
        register(registry, "webhook.processing.depth",
                "Jobs picked up by a worker and not yet completed",
                r -> listLength(RedisKeys.PROCESSING));
        register(registry, "webhook.retry.depth",
                "Jobs waiting on exponential backoff before another attempt",
                r -> retryQueue.size());
        register(registry, "webhook.dlq.depth",
                "Jobs permanently failed and awaiting manual attention",
                r -> deadLetters.size());
    }

    private void register(MeterRegistry registry, String name, String description,
                          ToDoubleFunction<QueueDepthMetrics> reader) {
        // Passing 'this' (a Spring singleton) prevents Micrometer's weak reference from being GC'd.
        Gauge.builder(name, this, reader)
                .description(description)
                .register(registry);
    }

    private double listLength(String key) {
        try {
            Long length = redis.opsForList().size(key);
            return length == null ? UNREADABLE : length;
        } catch (Exception e) {
            log.debug("Could not read length of '{}' for gauge: {}", key, e.toString());
            return UNREADABLE;
        }
    }
}
