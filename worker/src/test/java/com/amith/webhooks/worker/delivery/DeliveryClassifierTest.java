package com.amith.webhooks.worker.delivery;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("DeliveryClassifier")
class DeliveryClassifierTest {

    @ParameterizedTest
    @ValueSource(ints = {200, 201, 202, 204, 299})
    void twoXxIsDelivered(int status) {
        assertThat(DeliveryClassifier.classify(DeliveryResult.responded(status, 10)))
                .isEqualTo(DeliveryOutcome.DELIVERED);
    }

    @Test
    void noResponseIsRetriable() {
        assertThat(DeliveryClassifier.classify(DeliveryResult.failed(10_000, "timeout after 10000ms")))
                .isEqualTo(DeliveryOutcome.RETRIABLE);
    }

    @ParameterizedTest
    @ValueSource(ints = {500, 502, 503, 504, 522, 429, 408})
    void transientHttpStatusesAreRetriable(int status) {
        assertThat(DeliveryClassifier.classify(DeliveryResult.responded(status, 25)))
                .isEqualTo(DeliveryOutcome.RETRIABLE);
    }

    @ParameterizedTest
    @ValueSource(ints = {301, 302, 307, 400, 401, 403, 404, 410, 418, 422})
    void redirectsAndClientErrorsArePermanent(int status) {
        assertThat(DeliveryClassifier.classify(DeliveryResult.responded(status, 15)))
                .isEqualTo(DeliveryOutcome.PERMANENT);
    }
}
