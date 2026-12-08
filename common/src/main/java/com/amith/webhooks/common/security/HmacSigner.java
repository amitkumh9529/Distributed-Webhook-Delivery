package com.amith.webhooks.common.security;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.util.HexFormat;

/**
 * Computes HMAC-SHA256 webhook signatures over {@code <timestampSeconds>.<payload>}.
 *
 * <p>Stateless and parameter-driven so the caller supplies the secret per call (supporting
 * clean testing and zero stale cached secrets). Signing happens at delivery time, not
 * enqueue time, so retries never carry expired timestamps.
 */
public final class HmacSigner {

    private static final String ALGORITHM = "HmacSHA256";

    public static final String SIGNATURE_HEADER = "X-Webhook-Signature";
    public static final String VERSION_TAG = "v1";

    private HmacSigner() {
        throw new AssertionError("HmacSigner is a utility class and is never instantiated");
    }

    /** Builds the exact signed input {@code <timestampSeconds>.<payload>}. */
    public static String signedString(long timestampSeconds, String payload) {
        // Explicit null guard so string concatenation never silently signs literal "null".
        if (payload == null) {
            throw new IllegalArgumentException("payload must not be null");
        }
        return timestampSeconds + "." + payload;
    }

    /** Computes the 64-character lowercase hex HMAC-SHA256 digest using UTF-8 secret bytes. */
    public static String hexSignature(long timestampSeconds, String payload, String secret) {
        // Reject empty/blank keys: HMAC permits empty keys and would silently emit forgeable tags.
        if (secret == null || secret.isBlank()) {
            throw new IllegalArgumentException(
                    "HMAC secret must not be null or blank — refusing to sign with an empty key");
        }

        String toSign = signedString(timestampSeconds, payload);
        try {
            Mac mac = Mac.getInstance(ALGORITHM);
            mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), ALGORITHM));
            byte[] raw = mac.doFinal(toSign.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(raw);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("HMAC-SHA256 is unavailable in this JVM", e);
        }
    }

    /** Formats the full signature header value: {@code t=<timestampSeconds>,v1=<hex>}. */
    public static String headerValue(long timestampSeconds, String payload, String secret) {
        return "t=" + timestampSeconds + "," + VERSION_TAG + "="
                + hexSignature(timestampSeconds, payload, secret);
    }
}
