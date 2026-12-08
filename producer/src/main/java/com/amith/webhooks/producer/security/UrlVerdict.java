package com.amith.webhooks.producer.security;

/**
 * Classifies whether an incoming {@code subscriber_url} passed the SSRF gate and supplies
 * the safe caller-facing message on rejection.
 *
 * <p>Internal diagnostics (resolved IP, hostname) stay in {@link UrlSafety.Result#detail()} for
 * server logs only, so a caller cannot use {@code 400} replies to probe private networks.
 */
public enum UrlVerdict {

    VALID(""),
    NOT_A_URL("subscriber_url must be a valid absolute URL"),
    SCHEME_NOT_ALLOWED("subscriber_url must use http or https"),
    UNRESOLVABLE("subscriber_url host could not be resolved"),
    // Deliberately vague: never reveal which IP range matched or what address was resolved.
    BLOCKED_ADDRESS("subscriber_url is not an allowed destination");

    private final String publicMessage;

    UrlVerdict(String publicMessage) {
        this.publicMessage = publicMessage;
    }

    /** Caller-safe error sentence; never widen this to include resolved IP addresses. */
    public String publicMessage() {
        return publicMessage;
    }
}
