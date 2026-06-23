package com.raven.ingestion;

import jakarta.persistence.EntityManager;
import jakarta.persistence.PersistenceContext;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Every operation that needs its own transaction boundary lives here, and only here.
 * REQUIRES_NEW only works across a bean boundary, so the brain and the processor call into
 * this class rather than self-invoking. Managed-entity mutations flush on commit — no explicit save.
 */
@Service
@RequiredArgsConstructor
public class IngestionTx {

    private final IngestionAuditLogRepository jobs;

    @PersistenceContext
    private EntityManager em;

    @Value("${ingestion.max-retries:3}")
    private int maxRetries;

    @Value("${ingestion.retry-cooldown:PT5M}")
    private Duration retryCooldown;

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public UUID register(String bucket, String objectName, Map<String, Object> header, Map<String, Object> body) {
        return jobs.save(IngestionAuditLog.created(bucket, objectName, header, body)).getId();
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void claimAndStartProcessing(UUID id) {
        var job = jobs.findById(id).orElseThrow();
        job.markProcessing();
        jobs.saveAndFlush(job);                          // @Version guard fires here, inside the tx
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void heartbeat(UUID id) {
        jobs.touchHeartbeat(id);                         // bare UPDATE: no load, no version bump
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void note(UUID id, String event, Map<String, Object> data) {
        jobs.findById(id).orElseThrow().note(event, data);
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void complete(UUID id, IngestionResult result) {
        jobs.findById(id).orElseThrow().markCompleted(result);
    }

    /** Persists the failure transition durably, then returns the outcome so the caller can raise an incident on POISON. */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public AuditState fail(UUID id, String error) {
        var job = jobs.findById(id).orElseThrow();
        job.recordFailure(error, maxRetries, retryCooldown);
        return job.getStatus();
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void saveBatch(List<?> batch) {
        for (Object e : batch) em.merge(e);              // deterministic ids → upsert
        em.flush();
        em.clear();                                      // detach so an 880k-row file does not balloon the heap
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public boolean adminReset(UUID id, String bucket, String objectName) {
        return jobs.adminReset(id, bucket, objectName) == 1;
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public boolean adminDismiss(UUID id) {
        return jobs.adminDismiss(id) == 1;
    }
}
