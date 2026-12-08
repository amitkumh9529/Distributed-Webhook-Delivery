package com.amith.webhooks.worker.retry;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Capped exponential backoff (1s, 2s, 4s, 8s, 16s) with ±20% jitter to prevent
 * synchronized retry storms (thundering herd).
 */
public final class RetryBackoff {

    private RetryBackoff() {
    }

    private static final Duration BASE_DELAY = Duration.ofSeconds(1);
    private static final Duration MAX_DELAY = Duration.ofSeconds(16);
    private static final double JITTER_FACTOR = 0.2;

    /**
     * Deterministic nominal delay for {@code failedAttemptNumber} (1-based), capped at 16s.
     */
    public static Duration baseDelay(int failedAttemptNumber) {
        if (failedAttemptNumber < 1) {
            throw new IllegalArgumentException(
                    "failedAttemptNumber must be >= 1, was " + failedAttemptNumber);
        }
        // Clamp exponent before bit-shift: Java int/long shifts mask shift counts (1 << 32 wraps).
        int exponent = Math.min(failedAttemptNumber - 1, 32);
        long multiplier = 1L << exponent;
        Duration delay = BASE_DELAY.multipliedBy(multiplier);
        return delay.compareTo(MAX_DELAY) > 0 ? MAX_DELAY : delay;
    }

    /**
     * Actual delay with random ±20% jitter using {@link ThreadLocalRandom} (no contention).
     */
    public static Duration nextDelay(int failedAttemptNumber) {
        long baseMillis = baseDelay(failedAttemptNumber).toMillis();
        long spread = (long) (baseMillis * JITTER_FACTOR);
        long offset = ThreadLocalRandom.current().nextLong(-spread, spread + 1);
        return Duration.ofMillis(Math.max(0, baseMillis + offset));
    }
}
