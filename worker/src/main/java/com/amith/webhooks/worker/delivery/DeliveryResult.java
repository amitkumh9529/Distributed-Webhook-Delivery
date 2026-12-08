package com.amith.webhooks.worker.delivery;

/**
 * Facts of a single outbound delivery attempt: HTTP status (or null if unreachable),
 * monotonic duration in milliseconds, and short failure reason.
 */
public record DeliveryResult(
        Integer statusCode,
        long durationMs,
        String failureReason
) {

    /** Any 2xx HTTP response counts as delivered. */
    public boolean succeeded() {
        return statusCode != null && statusCode >= 200 && statusCode < 300;
    }

    /** Distinguishes an HTTP error response from a transport failure with no response. */
    public boolean hasResponse() {
        return statusCode != null;
    }

    public static DeliveryResult failed(long durationMs, String failureReason) {
        return new DeliveryResult(null, durationMs, failureReason);
    }

    public static DeliveryResult responded(int statusCode, long durationMs) {
        return new DeliveryResult(statusCode, durationMs, null);
    }

    public String describe() {
        return hasResponse()
                ? statusCode + " in " + durationMs + "ms"
                : "no response after " + durationMs + "ms (" + failureReason + ")";
    }
}
