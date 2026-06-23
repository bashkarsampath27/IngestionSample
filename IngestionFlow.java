package com.raven.ingestion;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.Map;
import java.util.UUID;

/**
 * THE BRAIN. Owns one job's lifecycle end to end:
 *   claim -> fetch source -> load lookup -> process -> complete | fail (+ incident on poison).
 * Knows nothing about locks, scheduling, or other pods — that is IngestionSchedulers' job.
 * Everything marked DOMAIN is the only thing you reimplement per pipeline.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class IngestionFlow {

    private final IngestionTx tx;
    private final IngestionProcessor processor;
    private final IngestionAuditLogRepository jobs;

    public void processJob(UUID id) {
        tx.claimAndStartProcessing(id);                              // -> PROCESSING (@Version guarded)
        var job = jobs.findById(id).orElseThrow();
        try {
            byte[] file = download(job.getBucket(), job.getObjectName());          // DOMAIN
            tx.note(id, "GCS_FETCHED", Map.of("bytes", file.length));
            tx.heartbeat(id);                                        // reset liveness clock before a long parse begins

            Map<String, double[]> centroids = loadPostalCentroids();              // DOMAIN
            IngestionResult result = processor.process(file, centroids, id);

            tx.complete(id, result);
        } catch (Exception e) {
            AuditState outcome = tx.fail(id, e.getMessage());        // persisted durably first
            if (outcome == AuditState.FAILURE_POISON) callForIncident(id, e);
            throw e;                                                 // ends this drain cycle; scheduler resumes/halts next tick
        }
    }

    // ---- DOMAIN extension points ----

    private byte[] download(String bucket, String objectName) {
        // TODO DOMAIN: fetch from GCS (com.google.cloud.storage).
        throw new UnsupportedOperationException("wire GCS download for " + bucket + "/" + objectName);
    }

    private Map<String, double[]> loadPostalCentroids() {
        // TODO DOMAIN: load postal-code -> {lat, lon} centroid lookup once per run.
        return Map.of();
    }

    private void callForIncident(UUID id, Exception e) {
        // TODO DOMAIN: PagerDuty / OpsGenie / Slack. MUST be synchronous with an explicit timeout.
        // Pass on-call everything without a DB query: job id, bucket/object, error, retry_count, last state entry.
        log.error("INCIDENT — job {} reached FAILURE_POISON: {}", id, e.toString(), e);
    }
}
