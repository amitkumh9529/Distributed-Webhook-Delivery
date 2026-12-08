package com.amith.webhooks.common.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

/**
 * Public HTTP request contract accepted at {@code POST /events}.
 *
 * <p>Kept separate from {@link DeliveryJob} so callers cannot supply or forge internal
 * delivery state such as {@code attempt_number} or {@code max_retries}.
 */
public record Event(

        @JsonProperty("event_id")
        @NotBlank(message = "event_id is required")
        @Pattern(
                regexp = "^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$",
                message = "event_id must be a UUID"
        )
        String eventId,

        // CASE_INSENSITIVE because RFC 3986 §3.1 defines URI schemes as case-insensitive.
        // Shallow syntax gate only; SSRF defense resolves DNS in UrlSafety.
        @JsonProperty("subscriber_url")
        @NotBlank(message = "subscriber_url is required")
        @Pattern(
                regexp = "^https?://.+",
                flags = Pattern.Flag.CASE_INSENSITIVE,
                message = "subscriber_url must start with http:// or https://"
        )
        String subscriberUrl,

        // Opaque JSON string capped at 64KB to protect in-memory Redis from oversized payloads.
        @JsonProperty("payload")
        @NotBlank(message = "payload is required")
        @Size(max = 65536, message = "payload must not exceed 64KB")
        String payload
) {
}
