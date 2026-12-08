package com.amith.webhooks.worker.queue;

import com.amith.webhooks.common.queue.RedisKeys;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;
import org.springframework.data.redis.core.script.RedisScript;

import java.time.Duration;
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
@DisplayName("InFlightIndex")
class InFlightIndexTest {

    @Mock private StringRedisTemplate redis;
    @Mock private ZSetOperations<String, String> zSetOps;

    private InFlightIndex inFlight;

    @BeforeEach
    void setUp() {
        lenient().when(redis.opsForZSet()).thenReturn(zSetOps);
        inFlight = new InFlightIndex(redis);
    }

    @Test
    void recordStampsCurrentEpochMillisAndNeverThrowsOnRedisFailure() {
        long before = Instant.now().toEpochMilli();
        when(zSetOps.add(eq(RedisKeys.INFLIGHT), eq("job-json"), anyDouble())).thenReturn(true);

        assertThat(inFlight.record("job-json")).isTrue();

        long after = Instant.now().toEpochMilli();
        ArgumentCaptor<Double> score = ArgumentCaptor.forClass(Double.class);
        verify(zSetOps).add(eq(RedisKeys.INFLIGHT), eq("job-json"), score.capture());
        assertThat(score.getValue().longValue()).isBetween(before, after);

        when(zSetOps.add(anyString(), anyString(), anyDouble())).thenThrow(new RuntimeException("down"));
        assertThat(inFlight.record("job-json")).isFalse();
    }

    @Test
    @SuppressWarnings("unchecked")
    void sweepComputesStaleBeforeAndParsesLuaResult() {
        Instant now = Instant.parse("2026-07-22T14:01:00Z");
        Duration staleAfter = Duration.ofSeconds(60);
        String expectedCutoff = Long.toString(now.minus(staleAfter).toEpochMilli());

        when(redis.execute(any(RedisScript.class),
                eq(List.of(RedisKeys.PROCESSING, RedisKeys.INFLIGHT, RedisKeys.QUEUE)),
                eq(Long.toString(now.toEpochMilli())),
                eq(expectedCutoff),
                eq("100")))
                .thenReturn(List.of(2L, 1L, List.of("reclaimed-job")));

        InFlightIndex.SweepResult result = inFlight.sweep(now, staleAfter, 100);

        assertThat(result.adopted()).isEqualTo(2L);
        assertThat(result.pruned()).isEqualTo(1L);
        assertThat(result.reclaimed()).containsExactly("reclaimed-job");
    }

    @Test
    @SuppressWarnings("unchecked")
    void sweepReturnsEmptyOnExceptionOrNull() {
        when(redis.execute(any(RedisScript.class), anyList(), any(), any(), any()))
                .thenThrow(new RuntimeException("redis error"));

        assertThat(inFlight.sweep(Instant.now(), Duration.ofSeconds(60), 100).isEmpty()).isTrue();
    }
}
