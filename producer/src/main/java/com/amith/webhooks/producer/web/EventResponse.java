package com.amith.webhooks.producer.web;

import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * HTTP {@code 202 Accepted} response body returned by {@code POST /events}.
 */
public record EventResponse(

        @JsonProperty("event_id")
        String eventId,

        @JsonProperty("status")
        String status
) {
}
