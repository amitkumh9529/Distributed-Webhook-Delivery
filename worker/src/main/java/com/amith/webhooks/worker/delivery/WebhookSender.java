package com.amith.webhooks.worker.delivery;

import com.amith.webhooks.common.model.DeliveryJob;
import com.amith.webhooks.common.security.HmacSigner;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.TimeoutException;

/**
 * Executes one outbound HTTP POST per delivery attempt and returns a {@link DeliveryResult}.
 *
 * <p>Deliberately decides nothing about retries or DLQ. Guarantees a bounded return time via
 * {@code hardTimeout} and never throws, so a hanging or unreachable subscriber cannot stall
 * or crash the polling thread.
 */
@Component
public class WebhookSender {

    private static final Logger log = LoggerFactory.getLogger(WebhookSender.class);

    /** Unsigned idempotency header so subscribers can deduplicate at-least-once deliveries. */
    public static final String EVENT_ID_HEADER = "X-Webhook-Event-Id";

    private final WebClient webClient;
    private final Duration hardTimeout;
    private final String hmacSecret;

    public WebhookSender(WebClient.Builder builder,
                         @Value("${webhook.http.timeout:10s}") Duration hardTimeout,
                         @Value("${webhook.hmac.secret}") String hmacSecret) {
        if (hmacSecret == null || hmacSecret.isBlank()) {
            throw new IllegalStateException(
                    "webhook.hmac.secret is missing or blank — refusing to start without a signing secret.");
        }
        this.hmacSecret = hmacSecret;
        // Build once from Spring's WebClient.Builder to share connection pools and Micrometer hooks.
        this.webClient = builder.build();
        this.hardTimeout = hardTimeout;
    }

    /**
     * Signs and POSTs {@code job.payload()} right now (fresh timestamp per attempt).
     * Never throws; transport errors and timeouts return {@link DeliveryResult#failed}.
     */
    public DeliveryResult send(DeliveryJob job) {
        long startNanos = System.nanoTime();

        // Sign at delivery time, not enqueue time, so retries never carry expired timestamps.
        long timestampSeconds = Instant.now().getEpochSecond();
        String signature = HmacSigner.headerValue(timestampSeconds, job.payload(), hmacSecret);

        try {
            Integer status = webClient.post()
                    .uri(job.subscriberUrl())
                    .contentType(MediaType.APPLICATION_JSON)
                    .header(HmacSigner.SIGNATURE_HEADER, signature)
                    .header(EVENT_ID_HEADER, job.eventId())
                    .bodyValue(job.payload())
                    // exchangeToMono treats 4xx/5xx as data rather than exceptions, and
                    // releaseBody() frees pooled Netty buffers to prevent connection leaks.
                    .exchangeToMono(response ->
                            response.releaseBody().thenReturn(response.statusCode().value()))
                    .timeout(hardTimeout)
                    .block();

            long durationMs = elapsedMs(startNanos);
            if (status == null) {
                return DeliveryResult.failed(durationMs, "no status returned");
            }
            return DeliveryResult.responded(status, durationMs);

        } catch (Exception e) {
            long durationMs = elapsedMs(startNanos);
            String reason = describeFailure(e);
            log.warn("Delivery failed for event {} to {} after {}ms: {}",
                    job.eventId(), job.subscriberUrl(), durationMs, reason);
            return DeliveryResult.failed(durationMs, reason);
        }
    }

    private String describeFailure(Exception e) {
        Throwable root = rootCause(e);
        if (e instanceof TimeoutException || root instanceof TimeoutException) {
            return "timeout after " + hardTimeout.toMillis() + "ms";
        }
        return root.getClass().getSimpleName() + ": " + root.getMessage();
    }

    private Throwable rootCause(Throwable t) {
        Throwable current = t;
        while (current.getCause() != null && current.getCause() != current) {
            current = current.getCause();
        }
        return current;
    }

    private static long elapsedMs(long startNanos) {
        return Duration.ofNanos(System.nanoTime() - startNanos).toMillis();
    }
}
