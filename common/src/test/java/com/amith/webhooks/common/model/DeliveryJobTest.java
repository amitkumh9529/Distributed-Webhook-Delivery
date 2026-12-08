package com.amith.webhooks.common.model;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayName("DeliveryJob")
class DeliveryJobTest {

    private static final String EVENT_ID = "3f2b7c1a-9d4e-4f6b-8a2c-1e5d7f9b3c4d";
    private static final String URL = "https://webhook.site/abc";
    private static final String PAYLOAD = "{\"order\":42}";

    private static Event sampleEvent() {
        return new Event(EVENT_ID, URL, PAYLOAD);
    }

    @Test
    @DisplayName("firstAttempt starts at attempt 1 and copies event fields")
    void firstAttemptStartsAtOne() {
        DeliveryJob job = DeliveryJob.firstAttempt(sampleEvent(), 5);

        assertThat(job.attemptNumber()).isEqualTo(1);
        assertThat(job.maxRetries()).isEqualTo(5);
        assertThat(job.eventId()).isEqualTo(EVENT_ID);
        assertThat(job.subscriberUrl()).isEqualTo(URL);
        assertThat(job.payload()).isEqualTo(PAYLOAD);
        assertThat(job.enqueuedAt()).isNotNull();
    }

    @Test
    @DisplayName("nextAttempt returns a new immutable copy and preserves enqueuedAt")
    void nextAttemptPreservesIdentityAndEnqueueTime() {
        DeliveryJob first = DeliveryJob.firstAttempt(sampleEvent(), 5);
        DeliveryJob second = first.nextAttempt();

        assertThat(second).isNotSameAs(first);
        assertThat(first.attemptNumber()).isEqualTo(1);
        assertThat(second.attemptNumber()).isEqualTo(2);
        assertThat(second.eventId()).isEqualTo(first.eventId());
        assertThat(second.subscriberUrl()).isEqualTo(first.subscriberUrl());
        assertThat(second.payload()).isEqualTo(first.payload());
        assertThat(second.maxRetries()).isEqualTo(first.maxRetries());
        assertThat(second.enqueuedAt()).isEqualTo(first.enqueuedAt());
    }

    @Test
    @DisplayName("hasRetriesLeft enforces exact boundary: attempt <= maxRetries")
    void retryBudgetBoundaryIsExact() {
        DeliveryJob atLimit = new DeliveryJob(EVENT_ID, URL, PAYLOAD, 5, 5, Instant.now());
        DeliveryJob pastLimit = new DeliveryJob(EVENT_ID, URL, PAYLOAD, 6, 5, Instant.now());
        DeliveryJob zeroRetries = DeliveryJob.firstAttempt(sampleEvent(), 0);

        assertThat(atLimit.hasRetriesLeft()).isTrue();
        assertThat(pastLimit.hasRetriesLeft()).isFalse();
        assertThat(zeroRetries.attemptNumber()).isEqualTo(1);
        assertThat(zeroRetries.hasRetriesLeft()).isFalse();
    }

    @Test
    @DisplayName("canonical constructor rejects invalid counts and null fields")
    void rejectsInvalidInvariants() {
        assertThatThrownBy(() -> new DeliveryJob(EVENT_ID, URL, PAYLOAD, 0, 5, Instant.now()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("attemptNumber");

        assertThatThrownBy(() -> new DeliveryJob(EVENT_ID, URL, PAYLOAD, 1, -1, Instant.now()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("maxRetries");

        assertThatThrownBy(() -> new DeliveryJob(null, URL, PAYLOAD, 1, 5, Instant.now()))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("eventId");

        assertThatThrownBy(() -> new DeliveryJob(EVENT_ID, null, PAYLOAD, 1, 5, Instant.now()))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("subscriberUrl");

        assertThatThrownBy(() -> new DeliveryJob(EVENT_ID, URL, null, 1, 5, Instant.now()))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("payload");

        assertThatThrownBy(() -> new DeliveryJob(EVENT_ID, URL, PAYLOAD, 1, 5, null))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("enqueuedAt");
    }
}
