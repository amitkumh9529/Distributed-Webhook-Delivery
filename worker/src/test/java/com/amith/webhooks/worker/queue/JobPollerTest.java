package com.amith.webhooks.worker.queue;

import com.amith.webhooks.common.model.DeliveryJob;
import com.amith.webhooks.common.model.DlqReason;
import com.amith.webhooks.common.model.Event;
import com.amith.webhooks.common.queue.JobCodec;
import com.amith.webhooks.common.queue.RedisKeys;
import com.amith.webhooks.worker.delivery.DeliveryResult;
import com.amith.webhooks.worker.delivery.WebhookSender;
import com.amith.webhooks.worker.dlq.DeadLetterQueue;
import com.amith.webhooks.worker.persistence.DeliveryAttempt;
import com.amith.webhooks.worker.persistence.DeliveryAttemptRepository;
import com.amith.webhooks.worker.retry.RetryQueue;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.ListOperations;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.time.Duration;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
@DisplayName("JobPoller.handle")
class JobPollerTest {

    @Mock private StringRedisTemplate redis;
    @Mock private ListOperations<String, String> listOps;
    @Mock private WebhookSender sender;
    @Mock private DeliveryAttemptRepository attempts;
    @Mock private RetryQueue retryQueue;
    @Mock private DeadLetterQueue deadLetters;
    @Mock private InFlightIndex inFlight;

    private JobPoller poller;

    private static final String EVENT_ID = "3f2504e0-4f89-11d3-9a0c-0305e82c3301";
    private static final String URL = "https://8.8.8.8/webhooks";

    @BeforeEach
    void setUp() {
        lenient().when(redis.opsForList()).thenReturn(listOps);
        poller = new JobPoller(redis, sender, attempts, retryQueue, deadLetters, inFlight);
    }

    private DeliveryJob job(int attempt, int maxRetries) {
        DeliveryJob j = DeliveryJob.firstAttempt(new Event(EVENT_ID, URL, "payload"), maxRetries);
        for (int i = 1; i < attempt; i++) {
            j = j.nextAttempt();
        }
        return j;
    }

    private void repositorySavesSuccessfully(DeliveryJob j, DeliveryResult result) {
        when(attempts.save(any(DeliveryAttempt.class))).thenReturn(DeliveryAttempt.of(j, result));
    }

    private void ackRemovesOneEntry() {
        when(listOps.remove(eq(RedisKeys.PROCESSING), eq(1L), anyString())).thenReturn(1L);
    }

    @Nested
    @DisplayName("2xx delivered — record-before-ack ordering")
    class Delivered {

        @Test
        void recordsPostgresRowBeforeRemovingFromProcessing() {
            DeliveryJob j = job(1, 5);
            String json = JobCodec.toJson(j);
            DeliveryResult ok = DeliveryResult.responded(200, 12);

            when(sender.send(any(DeliveryJob.class))).thenReturn(ok);
            repositorySavesSuccessfully(j, ok);
            ackRemovesOneEntry();

            poller.handle(json);

            InOrder ordering = inOrder(attempts, listOps, inFlight);
            ordering.verify(attempts).save(any(DeliveryAttempt.class));
            ordering.verify(listOps).remove(RedisKeys.PROCESSING, 1L, json);
            ordering.verify(inFlight).forget(json);
        }

        @Test
        void failedPostgresWriteLeavesJobInProcessing() {
            DeliveryJob j = job(1, 5);
            when(sender.send(any(DeliveryJob.class))).thenReturn(DeliveryResult.responded(200, 12));
            when(attempts.save(any(DeliveryAttempt.class))).thenThrow(new RuntimeException("db down"));

            poller.handle(JobCodec.toJson(j));

            verify(listOps, never()).remove(anyString(), any(Long.class), anyString());
            verify(inFlight, never()).forget(anyString());
        }

        @Test
        void failedAckDoesNotForgetInFlightEntry() {
            DeliveryJob j = job(1, 5);
            String json = JobCodec.toJson(j);
            DeliveryResult ok = DeliveryResult.responded(200, 12);

            when(sender.send(any(DeliveryJob.class))).thenReturn(ok);
            repositorySavesSuccessfully(j, ok);
            when(listOps.remove(eq(RedisKeys.PROCESSING), eq(1L), anyString())).thenReturn(0L);

            poller.handle(json);

            verify(inFlight, never()).forget(anyString());
        }
    }

    @Nested
    @DisplayName("permanent failures -> immediate DLQ")
    class PermanentFailure {

        @ParameterizedTest
        @ValueSource(ints = {302, 400, 401, 403, 404, 422})
        void nonRetriableStatusesGoStraightToDlq(int status) {
            DeliveryJob j = job(1, 5);
            String json = JobCodec.toJson(j);
            DeliveryResult rejected = DeliveryResult.responded(status, 15);

            when(sender.send(any(DeliveryJob.class))).thenReturn(rejected);
            repositorySavesSuccessfully(j, rejected);

            poller.handle(json);

            verify(deadLetters).deadLetter(eq(json), any(DeliveryJob.class),
                    eq(DlqReason.NON_RETRIABLE_RESPONSE), eq(rejected));
            verify(retryQueue, never()).schedule(any(), any());
        }
    }

    @Nested
    @DisplayName("retriable failures -> schedule-before-release and budget boundary")
    class RetriableFailure {

        @Test
        void schedulesRetryBeforeRemovingFromProcessing() {
            DeliveryJob j = job(1, 5);
            String json = JobCodec.toJson(j);
            DeliveryResult failed = DeliveryResult.responded(503, 40);

            when(sender.send(any(DeliveryJob.class))).thenReturn(failed);
            repositorySavesSuccessfully(j, failed);
            when(retryQueue.schedule(any(DeliveryJob.class), any(Instant.class))).thenReturn(true);
            ackRemovesOneEntry();

            Instant before = Instant.now();
            poller.handle(json);

            InOrder ordering = inOrder(retryQueue, listOps, inFlight);
            ordering.verify(retryQueue).schedule(any(DeliveryJob.class), any(Instant.class));
            ordering.verify(listOps).remove(RedisKeys.PROCESSING, 1L, json);
            ordering.verify(inFlight).forget(json);

            ArgumentCaptor<DeliveryJob> nextCap = ArgumentCaptor.forClass(DeliveryJob.class);
            ArgumentCaptor<Instant> dueCap = ArgumentCaptor.forClass(Instant.class);
            verify(retryQueue).schedule(nextCap.capture(), dueCap.capture());
            assertThat(nextCap.getValue().attemptNumber()).isEqualTo(2);
            assertThat(dueCap.getValue()).isAfter(before).isBefore(before.plus(Duration.ofSeconds(5)));
        }

        @Test
        void failedScheduleLeavesJobParkedInProcessing() {
            DeliveryJob j = job(1, 5);
            DeliveryResult failed = DeliveryResult.responded(500, 20);

            when(sender.send(any(DeliveryJob.class))).thenReturn(failed);
            repositorySavesSuccessfully(j, failed);
            when(retryQueue.schedule(any(DeliveryJob.class), any(Instant.class))).thenReturn(false);

            poller.handle(JobCodec.toJson(j));

            verify(listOps, never()).remove(anyString(), any(Long.class), anyString());
            verify(deadLetters, never()).deadLetter(any(), any(), any(), any());
        }

        @Test
        void attemptFiveOfFiveRetriesWhileAttemptSixExhaustsToDlq() {
            DeliveryJob attempt5 = job(5, 5);
            DeliveryResult failed = DeliveryResult.responded(503, 40);

            when(sender.send(any(DeliveryJob.class))).thenReturn(failed);
            repositorySavesSuccessfully(attempt5, failed);
            when(retryQueue.schedule(any(DeliveryJob.class), any(Instant.class))).thenReturn(true);
            ackRemovesOneEntry();

            poller.handle(JobCodec.toJson(attempt5));
            verify(retryQueue, times(1)).schedule(any(), any());
            verify(deadLetters, never()).deadLetter(any(), any(), any(), any());

            DeliveryJob attempt6 = job(6, 5);
            String json6 = JobCodec.toJson(attempt6);
            repositorySavesSuccessfully(attempt6, failed);

            poller.handle(json6);
            verify(deadLetters).deadLetter(eq(json6), any(DeliveryJob.class),
                    eq(DlqReason.RETRIES_EXHAUSTED), eq(failed));
        }
    }

    @Nested
    @DisplayName("poison pill -> immediate DLQ without hitting sender or Postgres")
    class PoisonPill {

        @Test
        void unparseableMessageIsDeadLetteredImmediately() {
            poller.handle("not-json");

            verify(deadLetters).deadLetterUnparseable(eq("not-json"), anyString());
            verify(sender, never()).send(any());
            verify(attempts, never()).save(any());
            verify(retryQueue, never()).schedule(any(), any());
        }
    }
}
