package com.raven.ingestion;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.TaskScheduler;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

/**
 * All cross-pod coordination in one place: win the pipeline lock, drain the queue in strict stream
 * order, keep the lock alive, reap stale locks/jobs. No domain logic. Because all three @Scheduled
 * methods share this class, ownsPipelineLock is just a field — no shared holder bean needed.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class IngestionSchedulers {

    private final PipelineLockRepository lock;
    private final IngestionAuditLogRepository jobs;
    private final IngestionFlow flow;

    @Value("${ingestion.lock-stale-threshold:PT5M}")
    private Duration lockStaleThreshold;

    @Value("${ingestion.processing-stuck-threshold:PT15M}")
    private Duration processingStuckThreshold;

    private final String podId = resolvePodId();
    private volatile boolean ownsPipelineLock = false;          // fast-path cache; DB owner_id is the authority

    /** The only worker loop. One pod wins the lock and drains; the rest no-op this tick. */
    @Scheduled(fixedDelayString = "${ingestion.scheduler-interval-ms:30000}")
    public void drain() {
        if (lock.tryAcquire(podId) == 0) return;               // lost the CAS — another pod is draining
        ownsPipelineLock = true;
        try {
            while (true) {
                if (jobs.existsByStatus(AuditState.FAILURE_POISON)) {
                    log.warn("FAILURE_POISON present — halting until an admin resets/dismisses every poison record");
                    break;
                }
                var next = jobs.findNextEligible();            // lowest non-terminal position, if claimable now
                if (next.isEmpty()) break;                     // queue empty or min position is in cooldown
                try {
                    flow.processJob(next.get().getId());
                } catch (Exception e) {
                    // Stream order means nothing behind a failed/cooling job can run, so end the cycle.
                    // Not a spin: the job is now RETRYABLE (cooldown gates it) or POISON (halt above), and we
                    // re-enter on the next tick. Also covers the rare post-claim OptimisticLock under janitor races.
                    log.warn("job {} ended drain cycle: {}", next.get().getId(), e.toString());
                    break;
                }
            }
        } finally {
            ownsPipelineLock = false;                          // stop the heartbeat racing the release
            lock.release(podId);
        }
    }

    /** Independent of job work — keeps the lock alive even through a multi-hour file. */
    @Scheduled(fixedDelayString = "${ingestion.lock-heartbeat-ms:30000}")
    public void renewLockHeartbeat() {
        if (!ownsPipelineLock) return;
        lock.renewHeartbeat(podId);                            // WHERE owner_id=:pod absorbs a stale boolean silently
    }

    /** Reaps a dead owner's lock and any job whose owner died mid-PROCESSING. */
    @Scheduled(fixedDelayString = "${ingestion.janitor-interval-ms:60000}")
    public void janitor() {
        lock.resetStaleLock(Instant.now().minus(lockStaleThreshold));
        jobs.releaseStuckProcessing(Instant.now().minus(processingStuckThreshold));
    }

    private static String resolvePodId() {
        var host = System.getenv("HOSTNAME");                  // set by Kubernetes; fallback keeps local dev unique
        return host != null ? host : "local-" + UUID.randomUUID();
    }

    /**
     * CRITICAL: Spring's default scheduler is single-threaded. The lock heartbeat would queue behind a
     * long drain(), the lock would go stale, and the janitor would yank it mid-job. Three threads —
     * one per @Scheduled method — so drain, heartbeat, and janitor run independently.
     * (If your component scan does not pick up this nested config, move @EnableScheduling to your
     *  @SpringBootApplication class.)
     */
    @Configuration
    @EnableScheduling
    static class SchedulingConfig {
        @Bean
        TaskScheduler taskScheduler() {
            var s = new ThreadPoolTaskScheduler();
            s.setPoolSize(3);
            s.setThreadNamePrefix("ingestion-sched-");
            s.initialize();
            return s;
        }
    }
}
