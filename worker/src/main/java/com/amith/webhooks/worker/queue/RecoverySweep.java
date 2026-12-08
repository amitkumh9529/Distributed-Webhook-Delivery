package com.amith.webhooks.worker.queue;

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

/**
 * Periodically sweeps {@code webhooks:processing} + {@code webhooks:inflight} to reclaim
 * jobs abandoned by crashed workers.
 */
@Component
public class RecoverySweep implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(RecoverySweep.class);

    private final InFlightIndex inFlight;
    private final Duration staleAfter;
    private final Duration pollInterval;
    private final int batchSize;

    private volatile boolean running = false;
    private Thread sweepThread;

    public RecoverySweep(InFlightIndex inFlight,
                         @Value("${webhook.sweep.stale-after:60s}") Duration staleAfter,
                         @Value("${webhook.sweep.poll-interval:10s}") Duration pollInterval,
                         @Value("${webhook.sweep.batch-size:100}") int batchSize) {
        this.inFlight = inFlight;
        this.staleAfter = staleAfter;
        this.pollInterval = pollInterval;
        this.batchSize = batchSize;
    }

    /** Stops before JobPoller so producers stop feeding before consumers stop draining. */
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
        sweepThread = new Thread(this::runForever, "recovery-sweep");
        sweepThread.setDaemon(true);
        sweepThread.start();
        log.info("Recovery sweep started — reclaiming jobs in '{}' idle > {}s, every {}s, batch {}",
                RedisKeys.PROCESSING, staleAfter.toSeconds(), pollInterval.toSeconds(), batchSize);
    }

    private void runForever() {
        while (running) {
            try {
                sweepOnce();
            } catch (Exception e) {
                log.error("Recovery sweep pass failed, continuing: {}", e.toString());
            }
            sleepQuietly(pollInterval);
        }
        log.info("Recovery sweep stopped.");
    }

    private void sweepOnce() {
        InFlightIndex.SweepResult result = inFlight.sweep(Instant.now(), staleAfter, batchSize);
        if (result.isEmpty()) {
            return;
        }
        if (result.adopted() > 0) {
            log.info("Adopted {} orphaned job(s) in '{}' — eligible for reclaim in {}s",
                    result.adopted(), RedisKeys.PROCESSING, staleAfter.toSeconds());
        }
        if (result.pruned() > 0) {
            log.info("Pruned {} stale index entr(ies) from '{}' (jobs already finished)",
                    result.pruned(), RedisKeys.INFLIGHT);
        }
        for (String json : result.reclaimed()) {
            try {
                DeliveryJob job = JobCodec.fromJson(json);
                log.warn("RECLAIMED event {} — no worker completed it within {}s, re-queued for attempt {} of {}",
                        job.eventId(), staleAfter.toSeconds(), job.attemptNumber(), job.maxRetries());
            } catch (IllegalArgumentException e) {
                log.warn("Reclaimed an unparseable message onto '{}': {}", RedisKeys.QUEUE, e.toString());
            }
        }
        if (!result.reclaimed().isEmpty()) {
            log.info("Recovery sweep re-queued {} abandoned job(s) from '{}' to '{}' ({} still in flight)",
                    result.reclaimed().size(), RedisKeys.PROCESSING, RedisKeys.QUEUE, inFlight.size());
        }
    }

    @Override
    public void stop() {
        log.info("Shutdown requested — stopping recovery sweep.");
        running = false;
        if (sweepThread != null) {
            try {
                sweepThread.join(pollInterval.plusSeconds(2).toMillis());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log.warn("Interrupted while waiting for the recovery sweep to finish.");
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
