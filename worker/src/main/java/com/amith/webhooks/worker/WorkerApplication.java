package com.amith.webhooks.worker;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Entry point for the webhook worker daemon.
 * Placed at {@code com.amith.webhooks.worker} so component scanning discovers all sub-packages.
 */
@SpringBootApplication
public class WorkerApplication {

    public static void main(String[] args) {
        SpringApplication.run(WorkerApplication.class, args);
    }
}
