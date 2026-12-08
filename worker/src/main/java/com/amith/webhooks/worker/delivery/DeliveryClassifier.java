package com.amith.webhooks.worker.delivery;

/**
 * Pure policy function mapping {@link DeliveryResult} facts to a {@link DeliveryOutcome}.
 */
public final class DeliveryClassifier {

    private DeliveryClassifier() {
    }

    public static DeliveryOutcome classify(DeliveryResult result) {
        if (result.succeeded()) {
            return DeliveryOutcome.DELIVERED;
        }
        // Timeouts, DNS errors, refused connections, TLS failures.
        if (!result.hasResponse()) {
            return DeliveryOutcome.RETRIABLE;
        }
        int status = result.statusCode();
        if (status >= 500) {
            return DeliveryOutcome.RETRIABLE;
        }
        if (status == 429 || status == 408) {
            return DeliveryOutcome.RETRIABLE;
        }
        // Fail fast on 3xx (redirects aren't followed for SSRF safety) and other 4xx.
        return DeliveryOutcome.PERMANENT;
    }
}
