package com.amith.webhooks.producer.web;

import com.amith.webhooks.producer.security.UrlVerdict;

/**
 * Raised when a subscriber URL fails the SSRF check so {@link GlobalExceptionHandler} can
 * log the internal diagnostic detail and return a safe {@code 400} payload to the caller.
 */
public class UnsafeUrlException extends RuntimeException {

    private final String eventId;
    private final UrlVerdict verdict;
    private final String detail;

    public UnsafeUrlException(String eventId, UrlVerdict verdict, String detail) {
        super(detail);
        this.eventId = eventId;
        this.verdict = verdict;
        this.detail = detail;
    }

    public String eventId() {
        return eventId;
    }

    public UrlVerdict verdict() {
        return verdict;
    }

    public String detail() {
        return detail;
    }
}
