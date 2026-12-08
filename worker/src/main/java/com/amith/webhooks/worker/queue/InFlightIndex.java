package com.amith.webhooks.worker.queue;

import com.amith.webhooks.common.queue.RedisKeys;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * Tracks pickup timestamps in {@code webhooks:inflight} so abandoned jobs from crashed
 * workers can be detected and reclaimed without per-worker heartbeats or locks.
 *
 * <p>Failsafe over {@code webhooks:processing} (the source of truth): failures here are
 * logged and never abort deliveries.
 */
@Component
public class InFlightIndex {

    private static final Logger log = LoggerFactory.getLogger(InFlightIndex.class);

    private static final RedisScript<List> SWEEP_SCRIPT =
            RedisScript.of(new ClassPathResource("scripts/reclaim-stale-jobs.lua"), List.class);

    private final StringRedisTemplate redis;

    public InFlightIndex(StringRedisTemplate redis) {
        this.redis = redis;
    }

    /** Records pickup epoch ms for {@code json}; never throws. */
    public boolean record(String json) {
        try {
            long now = Instant.now().toEpochMilli();
            Boolean added = redis.opsForZSet().add(RedisKeys.INFLIGHT, json, now);
            if (added == null) {
                log.error("Could not record pickup time in '{}' — Redis returned no result. Sweep will adopt.",
                        RedisKeys.INFLIGHT);
                return false;
            }
            return true;
        } catch (Exception e) {
            log.error("FAILED to record pickup time in '{}' — sweep will adopt: {}",
                    RedisKeys.INFLIGHT, e.toString());
            return false;
        }
    }

    /**
     * Clears pickup timestamp after confirmed {@code LREM == 1} from {@code webhooks:processing}.
     * Zero removed is normal if pickup stamp failed or crashed in the gap.
     */
    public void forget(String json) {
        try {
            Long removed = redis.opsForZSet().remove(RedisKeys.INFLIGHT, json);
            if (removed == null) {
                log.warn("Could not clear pickup time from '{}' — Redis returned no result.",
                        RedisKeys.INFLIGHT);
                return;
            }
            if (removed == 0) {
                log.debug("No pickup time to clear from '{}' — already absent.", RedisKeys.INFLIGHT);
            }
        } catch (Exception e) {
            log.error("FAILED to clear pickup time from '{}': {}", RedisKeys.INFLIGHT, e.toString());
        }
    }

    public record SweepResult(long adopted, long pruned, List<String> reclaimed) {
        static final SweepResult EMPTY = new SweepResult(0, 0, List.of());

        public boolean isEmpty() {
            return adopted == 0 && pruned == 0 && reclaimed.isEmpty();
        }
    }

    /** Runs one atomic adopt-and-reclaim Lua pass; never throws. */
    @SuppressWarnings("unchecked")
    public SweepResult sweep(Instant now, Duration staleAfter, int limit) {
        try {
            long nowMillis = now.toEpochMilli();
            long staleBefore = nowMillis - staleAfter.toMillis();

            List<Object> result = (List<Object>) redis.execute(
                    SWEEP_SCRIPT,
                    List.of(RedisKeys.PROCESSING, RedisKeys.INFLIGHT, RedisKeys.QUEUE),
                    Long.toString(nowMillis),
                    Long.toString(staleBefore),
                    Integer.toString(limit));

            if (result == null || result.size() < 3) {
                return SweepResult.EMPTY;
            }

            long adopted = ((Number) result.get(0)).longValue();
            long pruned = ((Number) result.get(1)).longValue();
            List<String> reclaimed = (List<String>) result.get(2);

            return new SweepResult(adopted, pruned, reclaimed == null ? List.of() : reclaimed);
        } catch (Exception e) {
            log.error("Recovery sweep failed — parked jobs keep timestamps for next pass: {}",
                    e.toString());
            return SweepResult.EMPTY;
        }
    }

    /** Current in-flight index cardinality, or {@code -1} if Redis is unreachable. */
    public long size() {
        try {
            Long count = redis.opsForZSet().zCard(RedisKeys.INFLIGHT);
            return count == null ? -1 : count;
        } catch (Exception e) {
            log.warn("Could not read size of '{}': {}", RedisKeys.INFLIGHT, e.toString());
            return -1;
        }
    }
}
