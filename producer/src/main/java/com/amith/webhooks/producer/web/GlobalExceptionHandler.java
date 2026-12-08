package com.amith.webhooks.producer.web;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.context.request.WebRequest;
import org.springframework.web.servlet.mvc.method.annotation.ResponseEntityExceptionHandler;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Translates validation failures, SSRF rejections, and unexpected errors into {@link ApiError}.
 *
 * <p>Extends {@link ResponseEntityExceptionHandler} so standard Spring MVC responses (405 Method
 * Not Allowed, 415 Unsupported Media Type, etc.) remain intact instead of being swallowed by
 * the catch-all {@code Exception.class} handler.
 */
@RestControllerAdvice
public class GlobalExceptionHandler extends ResponseEntityExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(GlobalExceptionHandler.class);

    @Override
    protected ResponseEntity<Object> handleMethodArgumentNotValid(
            MethodArgumentNotValidException ex,
            HttpHeaders headers,
            HttpStatusCode status,
            WebRequest request) {

        Map<String, String> fieldErrors = new LinkedHashMap<>();
        ex.getBindingResult().getFieldErrors().forEach(fe ->
                fieldErrors.putIfAbsent(toSnakeCase(fe.getField()), fe.getDefaultMessage()));

        return new ResponseEntity<>(
                ApiError.validation("Validation failed", fieldErrors),
                HttpStatus.BAD_REQUEST);
    }

    @Override
    protected ResponseEntity<Object> handleHttpMessageNotReadable(
            HttpMessageNotReadableException ex,
            HttpHeaders headers,
            HttpStatusCode status,
            WebRequest request) {

        return new ResponseEntity<>(
                ApiError.of(HttpStatus.BAD_REQUEST, "Malformed or unreadable JSON request body"),
                HttpStatus.BAD_REQUEST);
    }

    /**
     * Two-audience SSRF split: log resolved address internally, return vague verdict externally.
     */
    @ExceptionHandler(UnsafeUrlException.class)
    public ResponseEntity<ApiError> handleUnsafeUrl(UnsafeUrlException ex) {
        log.warn("Rejected event {} — unsafe subscriber_url: {}", ex.eventId(), ex.detail());
        return new ResponseEntity<>(
                ApiError.validation("Validation failed",
                        Map.of("subscriber_url", ex.verdict().publicMessage())),
                HttpStatus.BAD_REQUEST);
    }

    @ExceptionHandler(DuplicateEventException.class)
    public ResponseEntity<ApiError> handleDuplicateEvent(DuplicateEventException ex) {
        log.info("Rejected duplicate event {}", ex.eventId());
        return new ResponseEntity<>(
                ApiError.of(HttpStatus.CONFLICT, "Event has already been accepted"),
                HttpStatus.CONFLICT);
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<ApiError> handleUnexpected(Exception ex) {
        log.error("Unhandled exception while processing request", ex);
        return new ResponseEntity<>(
                ApiError.of(HttpStatus.INTERNAL_SERVER_ERROR, "An unexpected error occurred"),
                HttpStatus.INTERNAL_SERVER_ERROR);
    }

    private static String toSnakeCase(String camelCase) {
        return camelCase.replaceAll("([a-z])([A-Z])", "$1_$2").toLowerCase();
    }
}
