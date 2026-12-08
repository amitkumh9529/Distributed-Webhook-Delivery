package com.amith.webhooks.worker.health;

import com.amith.webhooks.worker.queue.JobPoller;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.stereotype.Component;

/**
 * Reports whether the worker's poll loop thread is alive to Kubernetes liveness probes.
 *
 * <p>Reads {@link JobPoller#isPollThreadAlive()} (JVM thread state) rather than
 * {@code isRunning()} (volatile flag that remains {@code true} if an {@link Error} kills the
 * thread). Spring strips {@code HealthIndicator} so this bean is named {@code pollLoop}.
 */
@Component
public class PollLoopHealthIndicator implements HealthIndicator {

    private final JobPoller poller;

    public PollLoopHealthIndicator(JobPoller poller) {
        this.poller = poller;
    }

    @Override
    public Health health() {
        if (poller.isPollThreadAlive()) {
            return Health.up()
                    .withDetail("pollThread", "alive")
                    .build();
        }
        return Health.down()
                .withDetail("pollThread", "not alive")
                .withDetail("consequence", "no jobs are being consumed from the queue")
                .build();
    }
}
