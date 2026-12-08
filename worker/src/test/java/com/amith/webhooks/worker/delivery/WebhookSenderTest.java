package com.amith.webhooks.worker.delivery;

import com.amith.webhooks.common.model.DeliveryJob;
import com.amith.webhooks.common.model.Event;
import com.amith.webhooks.common.security.HmacSigner;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.web.reactive.function.client.ClientRequest;
import org.springframework.web.reactive.function.client.ClientResponse;
import org.springframework.web.reactive.function.client.ExchangeFunction;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayName("WebhookSender")
class WebhookSenderTest {

    private static final String SECRET = "test-secret-do-not-use-in-production";

    private static DeliveryJob sampleJob() {
        return DeliveryJob.firstAttempt(
                new Event("3f2504e0-4f89-11d3-9a0c-0305e82c3301", "https://8.8.8.8/hook", "{\"ok\":true}"), 5);
    }

    @Test
    void refusesToConstructWithBlankHmacSecret() {
        assertThatThrownBy(() -> new WebhookSender(WebClient.builder(), Duration.ofSeconds(10), ""))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("hmac.secret");

        assertThatThrownBy(() -> new WebhookSender(WebClient.builder(), Duration.ofSeconds(10), "   "))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void sendsSignedPostWithEventIdHeaderAndReturnsStatusWithoutThrowingOn5xx() {
        AtomicReference<ClientRequest> captured = new AtomicReference<>();
        ExchangeFunction exchange = req -> {
            captured.set(req);
            return Mono.just(ClientResponse.create(HttpStatus.SERVICE_UNAVAILABLE).build());
        };

        WebhookSender sender = new WebhookSender(
                WebClient.builder().exchangeFunction(exchange), Duration.ofSeconds(10), SECRET);

        DeliveryJob job = sampleJob();
        DeliveryResult result = sender.send(job);

        assertThat(result.statusCode()).isEqualTo(503);
        assertThat(result.succeeded()).isFalse();
        assertThat(result.failureReason()).isNull();

        ClientRequest sent = captured.get();
        assertThat(sent.headers().getFirst(WebhookSender.EVENT_ID_HEADER)).isEqualTo(job.eventId());
        String sigHeader = sent.headers().getFirst(HmacSigner.SIGNATURE_HEADER);
        assertThat(sigHeader).startsWith("t=").contains(",v1=");

        // Verify signature matches exact timestamp + raw payload
        long ts = Long.parseLong(sigHeader.substring(2, sigHeader.indexOf(",v1=")));
        assertThat(sigHeader).isEqualTo(HmacSigner.headerValue(ts, job.payload(), SECRET));
    }

    @Test
    void timeoutAndTransportExceptionsReturnFailedResultInsteadOfThrowing() {
        ExchangeFunction slowExchange = req -> Mono.error(new TimeoutException("did not respond"));
        WebhookSender sender = new WebhookSender(
                WebClient.builder().exchangeFunction(slowExchange), Duration.ofSeconds(10), SECRET);

        DeliveryResult result = sender.send(sampleJob());

        assertThat(result.hasResponse()).isFalse();
        assertThat(result.statusCode()).isNull();
        assertThat(result.failureReason()).isEqualTo("timeout after 10000ms");
    }
}
