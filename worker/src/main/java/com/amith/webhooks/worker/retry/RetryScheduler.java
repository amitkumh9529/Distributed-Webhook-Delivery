package com.amith.webhooks.worker.retry;

import com.amith.webhooks.common.model.DeliveryJob;
import com.amith.webhooks.common.queue.JobCodec;
import com.amith.webhooks.common.queue.RedisKeys;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * Periodically promotes due retries from {@code webhooks:retry} onto {@code webhooks:queue}.
 * Runs on every worker pod; safe without locks because {@code claim-due-retries.lua} is atomic.
 */
@Component
public class RetryScheduler implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(RetryScheduler.class);

    private final RetryQueue retryQueue;
    private final Duration pollInterval;
    private final int batchSize;

    private volatile boolean running = false;
    private Thread schedulerThread;

    public RetryScheduler(RetryQueue retryQueue,
                          @Value("${webhook.retry.poll-interval:1s}") Duration pollInterval,
                          @Value("${webhook.retry.batch-size:100}") int batchSize) {
        this.retryQueue = retryQueue;
        this.pollInterval = pollInterval;
        this.batchSize = batchSize;
    }

    /** Stops one phase before JobPoller so producers stop feeding before consumers stop draining. */
    @Override
    public int getPhase() {
        return Integer.MAX_VALUE;
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public void start() {
        running = true;
        schedulerThread = new Thread(this::runForever, "retry-scheduler");
        // Daemon thread: JobPoller's non-daemon thread defines worker JVM liveness.
        schedulerThread.setDaemon(true);
        schedulerThread.start();
        log.info("Retry scheduler started — checking '{}' every {}ms, up to {} jobs per pass",
                RedisKeys.RETRY, pollInterval.toMillis(), batchSize);
    }

    private void runForever() {
        while (running) {
            try {
                promoteDueJobs();
            } catch (Exception e) {
                log.error("Retry scheduler pass failed, continuing: {}", e.toString());
            }
            sleepQuietly(pollInterval);
        }
        log.info("Retry scheduler stopped.");
    }

    private void promoteDueJobs() {
        List<String> promoted = retryQueue.claimDue(Instant.now(), batchSize);
        if (promoted.isEmpty()) {
            return;
        }
        for (String json : promoted) {
            try {
                DeliveryJob job = JobCodec.fromJson(json);
                log.info("Retry due — requeued event {} for attempt {} of {}",
                        job.eventId(), job.attemptNumber(), job.maxRetries());
            } catch (IllegalArgumentException e) {
                log.warn("Requeued an unparseable retry entry onto '{}': {}",
                        RedisKeys.QUEUE, e.toString());
            }
        }
        log.info("Promoted {} due job(s) from '{}' to '{}' ({} still waiting)",
                promoted.size(), RedisKeys.RETRY, RedisKeys.QUEUE, retryQueue.size());
    }

    @Override
    public void stop() {
        log.info("Shutdown requested — stopping retry scheduler.");
        running = false;
        if (schedulerThread != null) {
            try {
                schedulerThread.join(pollInterval.plusSeconds(2).toMillis());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log.warn("Interrupted while waiting for the retry scheduler to finish.");
            }
        }
    }

    private void sleepQuietly(Duration duration) {
        try {
            Thread.sleep(duration.toMillis());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            running = false;
        }
    }
}
