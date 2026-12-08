package com.amith.webhooks.producer.web;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import org.springframework.http.HttpStatus;

import java.time.Instant;
import java.util.Map;

/**
 * Uniform JSON error envelope returned for all producer error responses.
 */
@JsonInclude(JsonInclude.Include.NON_EMPTY)
public record ApiError(

        Instant timestamp,
        int status,
        String error,
        String message,

        @JsonProperty("field_errors")
        Map<String, String> fieldErrors
) {

    /** Builds a general error response without per-field details. */
    public static ApiError of(HttpStatus status, String message) {
        return new ApiError(Instant.now(), status.value(), status.getReasonPhrase(), message, Map.of());
    }

    /** Builds a {@code 400 Bad Request} response carrying per-field validation messages. */
    public static ApiError validation(String message, Map<String, String> fieldErrors) {
        return new ApiError(
                Instant.now(),
                HttpStatus.BAD_REQUEST.value(),
                HttpStatus.BAD_REQUEST.getReasonPhrase(),
                message,
                fieldErrors);
    }
}
