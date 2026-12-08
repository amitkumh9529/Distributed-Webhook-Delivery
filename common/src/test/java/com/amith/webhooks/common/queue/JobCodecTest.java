package com.amith.webhooks.common.queue;

import com.amith.webhooks.common.model.DeliveryJob;
import com.amith.webhooks.common.model.DlqEntry;
import com.amith.webhooks.common.model.DlqReason;
import com.amith.webhooks.common.model.Event;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayName("JobCodec")
class JobCodecTest {

    private static final String EVENT_ID = "3f2b7c1a-9d4e-4f6b-8a2c-1e5d7f9b3c4d";

    private static DeliveryJob sampleJob() {
        Event event = new Event(EVENT_ID, "https://webhook.site/abc", "{\"order\":42}");
        return DeliveryJob.firstAttempt(event, 5);
    }

    @Test
    @DisplayName("DeliveryJob round-trips unchanged with sub-second Instant precision")
    void roundTripsDeliveryJob() {
        Instant precise = Instant.parse("2026-07-22T14:03:11.482137Z");
        DeliveryJob original = new DeliveryJob(
                EVENT_ID, "https://webhook.site/abc", "{\"order\":42}", 1, 5, precise);

        DeliveryJob restored = JobCodec.fromJson(JobCodec.toJson(original));

        assertThat(restored).isEqualTo(original);
        assertThat(restored.enqueuedAt()).isEqualTo(precise);
    }

    @Test
    @DisplayName("wire JSON uses snake_case keys and ISO-8601 UTC timestamps")
    void usesAgreedWireFormat() {
        String json = JobCodec.toJson(sampleJob());

        assertThat(json)
                .contains("\"event_id\"")
                .contains("\"subscriber_url\"")
                .contains("\"payload\"")
                .contains("\"attempt_number\"")
                .contains("\"max_retries\"")
                .contains("\"enqueued_at\"")
                .doesNotContain("eventId")
                .doesNotContain("subscriberUrl")
                .containsPattern("\"enqueued_at\":\"\\d{4}-\\d{2}-\\d{2}T");
    }

    @Test
    @DisplayName("unknown fields are ignored for forward-compatible rolling deploys")
    void toleratesUnknownFields() {
        String fromNewerProducer = """
                {"event_id":"%s","subscriber_url":"https://webhook.site/abc",
                 "payload":"{}","attempt_number":1,"max_retries":5,
                 "enqueued_at":"2026-07-22T14:03:11.482Z",
                 "priority":"high"}
                """.formatted(EVENT_ID);

        DeliveryJob restored = JobCodec.fromJson(fromNewerProducer);

        assertThat(restored.eventId()).isEqualTo(EVENT_ID);
        assertThat(restored.attemptNumber()).isEqualTo(1);
    }

    @Test
    @DisplayName("malformed JSON and invariant-violating JSON both fail cleanly")
    void rejectsMalformedOrInvalidJobs() {
        assertThatThrownBy(() -> JobCodec.fromJson("{\"event_id\": \"abc\", "))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Failed to deserialize");

        String zeroAttempt = """
                {"event_id":"%s","subscriber_url":"https://webhook.site/abc",
                 "payload":"{}","attempt_number":0,"max_retries":5,
                 "enqueued_at":"2026-07-22T14:03:11.482Z"}
                """.formatted(EVENT_ID);

        assertThatThrownBy(() -> JobCodec.fromJson(zeroAttempt))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("DlqEntry round-trips and excludes derived replayable flag from wire JSON")
    void roundTripsDlqEntryWithoutDerivedField() {
        DeliveryJob job = sampleJob();
        String rawJob = JobCodec.toJson(job);
        Instant deadAt = Instant.parse("2026-07-22T14:04:00.123Z");

        DlqEntry failed = DlqEntry.forFailedJob(
                job, rawJob, DlqReason.NON_RETRIABLE_RESPONSE, 404, null, deadAt);
        String dlqJson = JobCodec.toJson(failed);

        assertThat(dlqJson).doesNotContain("replayable");
        assertThat(JobCodec.dlqEntryFromJson(dlqJson)).isEqualTo(failed);
        assertThat(failed.isReplayable()).isTrue();

        DlqEntry unparseable = DlqEntry.forUnparseableMessage("not-json", "JsonParseException", deadAt);
        assertThat(unparseable.isReplayable()).isFalse();
        assertThat(JobCodec.dlqEntryFromJson(JobCodec.toJson(unparseable))).isEqualTo(unparseable);
    }
}
