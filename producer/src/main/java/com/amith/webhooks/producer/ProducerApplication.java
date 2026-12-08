package com.amith.webhooks.producer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Entry point for the webhook producer HTTP ingest service.
 * Placed at the root {@code ...webhooks.producer} package so component scanning discovers
 * all sub-packages ({@code web}, {@code queue}, etc.).
 */
@SpringBootApplication
public class ProducerApplication {

    public static void main(String[] args) {
        SpringApplication.run(ProducerApplication.class, args);
    }
}
