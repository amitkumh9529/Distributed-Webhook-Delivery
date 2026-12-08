package com.amith.webhooks.worker.retry;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.HashSet;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayName("RetryBackoff")
class RetryBackoffTest {

    @Test
    void baseDelayFollowsCappedExponentialSchedule() {
        assertThat(RetryBackoff.baseDelay(1)).isEqualTo(Duration.ofSeconds(1));
        assertThat(RetryBackoff.baseDelay(2)).isEqualTo(Duration.ofSeconds(2));
        assertThat(RetryBackoff.baseDelay(3)).isEqualTo(Duration.ofSeconds(4));
        assertThat(RetryBackoff.baseDelay(4)).isEqualTo(Duration.ofSeconds(8));
        assertThat(RetryBackoff.baseDelay(5)).isEqualTo(Duration.ofSeconds(16));
        assertThat(RetryBackoff.baseDelay(6)).isEqualTo(Duration.ofSeconds(16));
        assertThat(RetryBackoff.baseDelay(40)).isEqualTo(Duration.ofSeconds(16));
    }

    @Test
    void rejectsAttemptBelowOne() {
        assertThatThrownBy(() -> RetryBackoff.baseDelay(0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> RetryBackoff.baseDelay(-1))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void nextDelayStaysWithinJitterBoundsAndVaries() {
        Set<Long> seenMillis = new HashSet<>();
        for (int i = 0; i < 50; i++) {
            long ms = RetryBackoff.nextDelay(3).toMillis(); // nominal 4000ms -> [3200, 4800]
            assertThat(ms).isBetween(3200L, 4800L);
            seenMillis.add(ms);
        }
        assertThat(seenMillis.size()).isGreaterThan(5);
    }
}
