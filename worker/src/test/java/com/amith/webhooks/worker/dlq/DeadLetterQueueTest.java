package com.amith.webhooks.worker.dlq;

import com.amith.webhooks.common.model.DeliveryJob;
import com.amith.webhooks.common.model.DlqEntry;
import com.amith.webhooks.common.model.DlqReason;
import com.amith.webhooks.common.model.Event;
import com.amith.webhooks.common.queue.JobCodec;
import com.amith.webhooks.common.queue.RedisKeys;
import com.amith.webhooks.worker.delivery.DeliveryResult;
import com.amith.webhooks.worker.queue.InFlightIndex;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.ListOperations;
import org.springframework.data.redis.core.StringRedisTemplate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
@DisplayName("DeadLetterQueue")
class DeadLetterQueueTest {

    @Mock private StringRedisTemplate redis;
    @Mock private ListOperations<String, String> listOps;
    @Mock private InFlightIndex inFlight;

    private DeadLetterQueue dlq;
    private SimpleMeterRegistry registry;

    @BeforeEach
    void setUp() {
        lenient().when(redis.opsForList()).thenReturn(listOps);
        registry = new SimpleMeterRegistry();
        dlq = new DeadLetterQueue(redis, inFlight, registry);
    }

    @Test
    void recordsDlqEntryBeforeRemovingFromProcessingAndForgettingInFlight() {
        DeliveryJob job = DeliveryJob.firstAttempt(
                new Event("3f2504e0-4f89-11d3-9a0c-0305e82c3301", "https://8.8.8.8/hook", "{\"x\":1}"), 5);
        String raw = JobCodec.toJson(job);

        when(listOps.leftPush(eq(RedisKeys.DLQ), anyString())).thenReturn(1L);
        when(listOps.remove(RedisKeys.PROCESSING, 1L, raw)).thenReturn(1L);

        boolean ok = dlq.deadLetter(raw, job, DlqReason.NON_RETRIABLE_RESPONSE, DeliveryResult.responded(404, 15));

        assertThat(ok).isTrue();
        InOrder order = inOrder(listOps, inFlight);
        order.verify(listOps).leftPush(eq(RedisKeys.DLQ), anyString());
        order.verify(listOps).remove(RedisKeys.PROCESSING, 1L, raw);
        order.verify(inFlight).forget(raw);

        ArgumentCaptor<String> dlqJson = ArgumentCaptor.forClass(String.class);
        verify(listOps).leftPush(eq(RedisKeys.DLQ), dlqJson.capture());
        DlqEntry entry = JobCodec.dlqEntryFromJson(dlqJson.getValue());
        assertThat(entry.reason()).isEqualTo(DlqReason.NON_RETRIABLE_RESPONSE);
        assertThat(entry.lastStatusCode()).isEqualTo(404);
        assertThat(entry.originalJob()).isEqualTo(raw);
        assertThat(registry.counter("webhook.dlq.entries", "reason", "NON_RETRIABLE_RESPONSE").count())
                .isEqualTo(1.0);
    }

    @Test
    void doesNotReleaseFromProcessingWhenDlqPushFails() {
        DeliveryJob job = DeliveryJob.firstAttempt(
                new Event("3f2504e0-4f89-11d3-9a0c-0305e82c3301", "https://8.8.8.8/hook", "{}"), 5);
        String raw = JobCodec.toJson(job);

        when(listOps.leftPush(eq(RedisKeys.DLQ), anyString())).thenThrow(new RuntimeException("redis down"));

        boolean ok = dlq.deadLetter(raw, job, DlqReason.RETRIES_EXHAUSTED, DeliveryResult.failed(10_000, "timeout"));

        assertThat(ok).isFalse();
        verify(listOps, never()).remove(eq(RedisKeys.PROCESSING), eq(1L), anyString());
        verify(inFlight, never()).forget(anyString());
    }

    @Test
    void deadLetterUnparseablePreservesRawBytes() {
        when(listOps.leftPush(eq(RedisKeys.DLQ), anyString())).thenReturn(1L);
        when(listOps.remove(RedisKeys.PROCESSING, 1L, "garbage")).thenReturn(1L);

        assertThat(dlq.deadLetterUnparseable("garbage", "JsonParseException")).isTrue();

        ArgumentCaptor<String> dlqJson = ArgumentCaptor.forClass(String.class);
        verify(listOps).leftPush(eq(RedisKeys.DLQ), dlqJson.capture());
        DlqEntry entry = JobCodec.dlqEntryFromJson(dlqJson.getValue());
        assertThat(entry.reason()).isEqualTo(DlqReason.UNPARSEABLE);
        assertThat(entry.originalJob()).isEqualTo("garbage");
        assertThat(entry.isReplayable()).isFalse();
    }
}
