package com.amith.webhooks.producer.web;

import com.amith.webhooks.common.model.Event;
import com.amith.webhooks.producer.queue.QueueService;
import com.amith.webhooks.producer.security.UrlSafety;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

/**
 * HTTP ingest controller exposing {@code POST /events}.
 */
@RestController
public class EventController {

    private final QueueService queueService;

    public EventController(QueueService queueService) {
        this.queueService = queueService;
    }

    /**
     * Validates event syntax via {@code @Valid}, enforces SSRF IP checks via {@link UrlSafety},
     * enqueues to Redis, and returns {@code 202 Accepted} without blocking on delivery.
     */
    @PostMapping("/events")
    public ResponseEntity<EventResponse> receive(@Valid @RequestBody Event event) {
        UrlSafety.Result urlCheck = UrlSafety.check(event.subscriberUrl());
        if (!urlCheck.isSafe()) {
            throw new UnsafeUrlException(event.eventId(), urlCheck.verdict(), urlCheck.detail());
        }

        queueService.enqueue(event);
        return ResponseEntity
                .status(HttpStatus.ACCEPTED)
                .body(new EventResponse(event.eventId(), "accepted"));
    }
}
