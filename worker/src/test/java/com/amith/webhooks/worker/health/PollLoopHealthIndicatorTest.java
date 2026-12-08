package com.amith.webhooks.worker.health;

import com.amith.webhooks.worker.queue.JobPoller;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.Status;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
@DisplayName("PollLoopHealthIndicator")
class PollLoopHealthIndicatorTest {

    @Mock
    private JobPoller poller;

    @Test
    void reportsUpWhenPollThreadIsAlive() {
        when(poller.isPollThreadAlive()).thenReturn(true);

        Health health = new PollLoopHealthIndicator(poller).health();

        assertThat(health.getStatus()).isEqualTo(Status.UP);
        assertThat(health.getDetails()).containsEntry("pollThread", "alive");
    }

    @Test
    void reportsDownWhenPollThreadHasTerminated() {
        when(poller.isPollThreadAlive()).thenReturn(false);

        Health health = new PollLoopHealthIndicator(poller).health();

        assertThat(health.getStatus()).isEqualTo(Status.DOWN);
        assertThat(health.getDetails()).containsEntry("pollThread", "not alive");
    }
}
