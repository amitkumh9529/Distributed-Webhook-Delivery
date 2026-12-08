package com.amith.webhooks.worker.retry;

import com.amith.webhooks.common.model.DeliveryJob;
import com.amith.webhooks.common.model.Event;
import com.amith.webhooks.common.queue.JobCodec;
import com.amith.webhooks.common.queue.RedisKeys;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;
import org.springframework.data.redis.core.script.RedisScript;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
@DisplayName("RetryQueue")
class RetryQueueTest {

    @Mock private StringRedisTemplate redis;
    @Mock private ZSetOperations<String, String> zSetOps;

    private RetryQueue retryQueue;
    private SimpleMeterRegistry registry;

    @BeforeEach
    void setUp() {
        lenient().when(redis.opsForZSet()).thenReturn(zSetOps);
        registry = new SimpleMeterRegistry();
        retryQueue = new RetryQueue(redis, registry);
    }

    private static DeliveryJob sampleJob() {
        return DeliveryJob.firstAttempt(
                new Event("3f2504e0-4f89-11d3-9a0c-0305e82c3301", "https://8.8.8.8/hook", "{}"), 5)
                .nextAttempt();
    }

    @Test
    void scheduleWritesDueEpochMillisAndHandlesDuplicateTrueOrFalseAsSuccess() {
        DeliveryJob job = sampleJob();
        Instant dueAt = Instant.parse("2026-07-22T14:00:00Z");

        when(zSetOps.add(RedisKeys.RETRY, JobCodec.toJson(job), (double) dueAt.toEpochMilli()))
                .thenReturn(true, false);

        assertThat(retryQueue.schedule(job, dueAt)).isTrue();
        assertThat(retryQueue.schedule(job, dueAt)).isTrue();
        assertThat(registry.counter("webhook.retries.scheduled").count()).isEqualTo(1.0);
    }

    @Test
    void scheduleReturnsFalseOnNullOrException() {
        DeliveryJob job = sampleJob();
        Instant dueAt = Instant.now();

        when(zSetOps.add(anyString(), anyString(), anyDouble())).thenReturn(null);
        assertThat(retryQueue.schedule(job, dueAt)).isFalse();

        when(zSetOps.add(anyString(), anyString(), anyDouble())).thenThrow(new RuntimeException("redis down"));
        assertThat(retryQueue.schedule(job, dueAt)).isFalse();
    }

    @Test
    @SuppressWarnings("unchecked")
    void claimDueExecutesLuaScriptAndNormalizesNullOrException() {
        Instant now = Instant.parse("2026-07-22T14:00:00Z");
        when(redis.execute(any(RedisScript.class), eq(List.of(RedisKeys.RETRY, RedisKeys.QUEUE)),
                eq(Long.toString(now.toEpochMilli())), eq("100")))
                .thenReturn(List.of("job-1"), null);

        assertThat(retryQueue.claimDue(now, 100)).containsExactly("job-1");
        assertThat(retryQueue.claimDue(now, 100)).isEmpty();

        when(redis.execute(any(RedisScript.class), anyList(), any(), any()))
                .thenThrow(new RuntimeException("timeout"));
        assertThat(retryQueue.claimDue(now, 100)).isEmpty();
    }

    @Test
    void sizeReturnsMinusOneWhenRedisFails() {
        when(zSetOps.zCard(RedisKeys.RETRY)).thenReturn(7L);
        assertThat(retryQueue.size()).isEqualTo(7L);

        when(zSetOps.zCard(RedisKeys.RETRY)).thenThrow(new RuntimeException("down"));
        assertThat(retryQueue.size()).isEqualTo(-1L);
        verify(zSetOps, org.mockito.Mockito.times(2)).zCard(RedisKeys.RETRY);
    }
}
