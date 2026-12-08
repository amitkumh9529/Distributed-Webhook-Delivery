package com.amith.webhooks.common.queue;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.amith.webhooks.common.model.DeliveryJob;
import com.amith.webhooks.common.model.DlqEntry;

/**
 * Shared JSON wire-format codec for Redis queue messages.
 *
 * <p>Owned in {@code common} with its own configured {@link ObjectMapper} so independent
 * Spring HTTP Jackson settings in producer or worker can never drift the queue format.
 */
public final class JobCodec {

    // ObjectMapper is thread-safe once configured; sharing one avoids rebuilding caches per message.
    private static final ObjectMapper MAPPER = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            // Human-readable ISO-8601 UTC strings instead of numeric epoch floats in redis-cli.
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
            // Forward-compatibility during rolling updates when producer and worker versions overlap.
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);

    private JobCodec() {
    }

    public static String toJson(DeliveryJob job) {
        try {
            return MAPPER.writeValueAsString(job);
        } catch (Exception e) {
            throw new IllegalStateException("Failed to serialize DeliveryJob " + job.eventId(), e);
        }
    }

    public static DeliveryJob fromJson(String json) {
        try {
            return MAPPER.readValue(json, DeliveryJob.class);
        } catch (Exception e) {
            throw new IllegalArgumentException("Failed to deserialize DeliveryJob from queue", e);
        }
    }

    public static String toJson(DlqEntry entry) {
        try {
            return MAPPER.writeValueAsString(entry);
        } catch (Exception e) {
            throw new IllegalStateException(
                    "Failed to serialize DlqEntry for event " + entry.eventId(), e);
        }
    }

    public static DlqEntry dlqEntryFromJson(String json) {
        try {
            return MAPPER.readValue(json, DlqEntry.class);
        } catch (Exception e) {
            throw new IllegalArgumentException("Failed to deserialize DlqEntry from the DLQ", e);
        }
    }
}
