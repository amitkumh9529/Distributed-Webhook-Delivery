package com.amith.webhooks.common.security;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayName("HmacSigner")
class HmacSignerTest {

    private static final String SECRET = "test-secret-do-not-use-in-production";
    private static final String OTHER_SECRET = "a-different-secret";

    private static final long TIMESTAMP = 1753996800L;
    private static final String PAYLOAD = "{\"order\":42,\"amount\":50}";

    // OpenSSL reference vectors:
    // printf '%s' '<ts>.<payload>' | openssl dgst -sha256 -hmac '<secret>' -hex
    private static final String EXPECTED =
            "32a2ded01d1b9a54133cbc62e39756e7fede2a8957b29143983531e5bf50968a";
    private static final String UNICODE_PAYLOAD = "{\"name\":\"José\",\"rocket\":\"🚀\"}";
    private static final String EXPECTED_UNICODE =
            "9b4075569757b8860a774946614c0cafe23b9d4ffdb746bba3b8628690173f7a";
    private static final String EXPECTED_ONE_SECOND_LATER =
            "4e92fd0f5ac98912f2c8486c095db02c08f597e95f7561af23b6464ac68135cb";
    private static final String EXPECTED_OTHER_SECRET =
            "263a1a3f4da911133058fe0060e7a0bf3b29ad52e3972de2a280df23b4204b74";

    @Test
    @DisplayName("matches independent OpenSSL HMAC-SHA256 output for ASCII and UTF-8 payloads")
    void matchesOpenSslVectors() {
        assertThat(HmacSigner.hexSignature(TIMESTAMP, PAYLOAD, SECRET)).isEqualTo(EXPECTED);
        assertThat(HmacSigner.hexSignature(TIMESTAMP, UNICODE_PAYLOAD, SECRET)).isEqualTo(EXPECTED_UNICODE);
    }

    @Test
    @DisplayName("timestamp and secret both alter the computed signature")
    void timestampAndSecretAreBoundIntoSignature() {
        assertThat(HmacSigner.hexSignature(TIMESTAMP + 1, PAYLOAD, SECRET))
                .isEqualTo(EXPECTED_ONE_SECOND_LATER)
                .isNotEqualTo(EXPECTED);

        assertThat(HmacSigner.hexSignature(TIMESTAMP, PAYLOAD, OTHER_SECRET))
                .isEqualTo(EXPECTED_OTHER_SECRET)
                .isNotEqualTo(EXPECTED);
    }

    @Test
    @DisplayName("signedString and headerValue follow exact wire contract without leaking secret or payload")
    void wireContractShape() {
        assertThat(HmacSigner.signedString(TIMESTAMP, PAYLOAD))
                .isEqualTo("1753996800.{\"order\":42,\"amount\":50}");

        assertThat(HmacSigner.hexSignature(TIMESTAMP, PAYLOAD, SECRET))
                .hasSize(64)
                .matches("[0-9a-f]{64}");

        String header = HmacSigner.headerValue(TIMESTAMP, PAYLOAD, SECRET);
        assertThat(header).isEqualTo("t=1753996800,v1=" + EXPECTED);
        assertThat(header).doesNotContain(PAYLOAD).doesNotContain(SECRET);
    }

    @Test
    @DisplayName("rejects null/blank secrets and null payloads")
    void guardsAgainstInvalidInputs() {
        assertThatThrownBy(() -> HmacSigner.hexSignature(TIMESTAMP, PAYLOAD, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("secret");
        assertThatThrownBy(() -> HmacSigner.hexSignature(TIMESTAMP, PAYLOAD, ""))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> HmacSigner.hexSignature(TIMESTAMP, PAYLOAD, "   "))
                .isInstanceOf(IllegalArgumentException.class);

        assertThatThrownBy(() -> HmacSigner.signedString(TIMESTAMP, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("payload");
    }
}
