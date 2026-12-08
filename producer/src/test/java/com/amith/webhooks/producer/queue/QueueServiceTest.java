package com.amith.webhooks.producer.queue;

import com.amith.webhooks.common.model.DeliveryJob;
import com.amith.webhooks.common.model.Event;
import com.amith.webhooks.common.queue.RedisKeys;
import com.amith.webhooks.producer.web.DuplicateEventException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.ListOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
@DisplayName("QueueService")
class QueueServiceTest {

    private static final String EVENT_ID = "3f2504e0-4f89-11d3-9a0c-0305e82c3301";
    private static final Duration TTL = Duration.ofHours(24);

    @Mock private StringRedisTemplate redis;
    @Mock private ValueOperations<String, String> valueOps;
    @Mock private ListOperations<String, String> listOps;

    private QueueService queueService;

    @BeforeEach
    void setUp() {
        lenient().when(redis.opsForValue()).thenReturn(valueOps);
        lenient().when(redis.opsForList()).thenReturn(listOps);
        queueService = new QueueService(redis, 5, TTL);
    }

    private static Event sampleEvent() {
        return new Event(EVENT_ID, "https://8.8.8.8/hook", "{\"ok\":true}");
    }

    @Test
    void claimsIdempotencyKeyBeforePushingToQueue() {
        String seenKey = RedisKeys.seenEvent(EVENT_ID);
        when(valueOps.setIfAbsent(seenKey, "1", TTL)).thenReturn(true);

        DeliveryJob job = queueService.enqueue(sampleEvent());

        assertThat(job.eventId()).isEqualTo(EVENT_ID);
        assertThat(job.attemptNumber()).isEqualTo(1);

        InOrder order = inOrder(valueOps, listOps);
        order.verify(valueOps).setIfAbsent(seenKey, "1", TTL);
        order.verify(listOps).leftPush(eq(RedisKeys.QUEUE), anyString());
    }

    @Test
    void rejectsDuplicateEventWithoutTouchingQueue() {
        String seenKey = RedisKeys.seenEvent(EVENT_ID);
        when(valueOps.setIfAbsent(seenKey, "1", TTL)).thenReturn(false);

        assertThatThrownBy(() -> queueService.enqueue(sampleEvent()))
                .isInstanceOf(DuplicateEventException.class)
                .hasMessageContaining(EVENT_ID);

        verify(listOps, never()).leftPush(anyString(), anyString());
    }

    @Test
    void rollsBackIdempotencyClaimWhenQueuePushFails() {
        String seenKey = RedisKeys.seenEvent(EVENT_ID);
        when(valueOps.setIfAbsent(seenKey, "1", TTL)).thenReturn(true);
        when(listOps.leftPush(eq(RedisKeys.QUEUE), anyString())).thenThrow(new RuntimeException("redis write failed"));

        assertThatThrownBy(() -> queueService.enqueue(sampleEvent()))
                .isInstanceOf(RuntimeException.class);

        verify(redis).delete(seenKey);
    }
}
