package com.amith.webhooks.producer.security;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.net.InetAddress;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("UrlSafety")
class UrlSafetyTest {

    @Nested
    @DisplayName("public destinations are accepted (anti-vacuity)")
    class PublicAllowed {

        @ParameterizedTest
        @ValueSource(strings = {
                "https://8.8.8.8/webhooks",
                "http://1.1.1.1:8080/hook",
                "HTTPS://8.8.8.8/hooks",
                "https://[2001:4860:4860::8888]/hook"
        })
        void publicLiteralUrlsAreSafe(String url) {
            UrlSafety.Result result = UrlSafety.check(url);
            assertThat(result.isSafe()).isTrue();
            assertThat(result.verdict()).isEqualTo(UrlVerdict.VALID);
        }

        @ParameterizedTest
        @ValueSource(strings = {"8.8.8.8", "1.1.1.1", "100.63.255.255", "100.128.0.1", "2001:4860:4860::8888"})
        void publicIpsAndCgnatBoundariesAreNotBlocked(String ip) throws Exception {
            assertThat(UrlSafety.isBlockedAddress(InetAddress.getByName(ip))).isFalse();
        }
    }

    @Nested
    @DisplayName("malformed URLs and disallowed schemes")
    class SyntaxAndScheme {

        @Test
        void rejectsNullAndBlank() {
            assertThat(UrlSafety.check(null).verdict()).isEqualTo(UrlVerdict.NOT_A_URL);
            assertThat(UrlSafety.check("   ").verdict()).isEqualTo(UrlVerdict.NOT_A_URL);
        }

        @ParameterizedTest
        @ValueSource(strings = {"/relative/path", "not a url", "http://", "https://bad_host/hook"})
        void rejectsMalformedOrHostlessUrls(String url) {
            UrlSafety.Result result = UrlSafety.check(url);
            assertThat(result.isSafe()).isFalse();
            assertThat(result.verdict()).isEqualTo(UrlVerdict.NOT_A_URL);
        }

        @ParameterizedTest
        @ValueSource(strings = {"ftp://8.8.8.8/file", "file:///etc/passwd", "gopher://8.8.8.8:70/1", "javascript:alert(1)"})
        void rejectsNonHttpSchemes(String url) {
            UrlSafety.Result result = UrlSafety.check(url);
            assertThat(result.isSafe()).isFalse();
            assertThat(result.verdict()).isEqualTo(UrlVerdict.SCHEME_NOT_ALLOWED);
        }
    }

    @Nested
    @DisplayName("internal, metadata, multicast, and CGNAT addresses are blocked")
    class BlockedAddresses {

        @ParameterizedTest
        @ValueSource(strings = {
                "http://127.0.0.1/hook",
                "http://127.0.1.1:8080/hook",
                "http://0.0.0.0/hook",
                "http://169.254.169.254/latest/meta-data/",
                "http://10.0.0.5/hook",
                "http://172.16.0.1/hook",
                "http://172.31.255.254/hook",
                "http://192.168.1.10/hook",
                "http://100.64.0.1/hook",
                "http://100.127.255.254/hook",
                "http://224.0.0.1/hook",
                "http://[::1]/hook",
                "http://[::]/hook",
                "http://[fc00::1]/hook",
                "http://[fd12:3456:789a::1]/hook",
                "http://[fe80::1]/hook",
                "http://real-subscriber.com@127.0.0.1/hook"
        })
        void blocksPrivateAndSpecialRanges(String url) {
            UrlSafety.Result result = UrlSafety.check(url);
            assertThat(result.isSafe()).isFalse();
            assertThat(result.verdict()).isEqualTo(UrlVerdict.BLOCKED_ADDRESS);
        }

        @Test
        void blocksNullInetAddress() {
            assertThat(UrlSafety.isBlockedAddress(null)).isTrue();
        }
    }
}
