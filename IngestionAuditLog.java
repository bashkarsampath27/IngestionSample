package com.raven.ingestion;

import jakarta.persistence.*;
import lombok.Getter;
import lombok.Value;
import org.hibernate.annotations.Generated;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.annotations.UuidGenerator;
import org.hibernate.generator.EventType;
import org.hibernate.type.SqlTypes;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * The job row AND its own state machine. All transitions live here as behaviour, not setters.
 * Safe to read-modify-write state_history in memory: the pipeline lock guarantees a single writer.
 */
@Getter
@Entity
@Table(name = "ingestion_audit_log")
public class IngestionAuditLog {

    @Value
    public static class StateEntry {
        String state;
        Instant timestamp;
        Map<String, Object> data;
    }

    @Id @GeneratedValue @UuidGenerator
    private UUID id;

    @Version
    private long version;

    @Generated(event = EventType.INSERT)                         // DB sequence assigns it; read back after insert
    @Column(name = "stream_position", insertable = false, updatable = false)
    private Long streamPosition;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 32)
    private AuditState status;

    @Column(name = "retry_count", nullable = false)
    private int retryCount;

    @Column(name = "retry_after")
    private Instant retryAfter;

    @Column(name = "request_received_at", nullable = false, updatable = false)
    private Instant requestReceivedAt;

    @Column(name = "status_updated_at", nullable = false)
    private Instant statusUpdatedAt;

    @Column(name = "heartbeat_at")                               // written only during PROCESSING — janitor trusts it alone
    private Instant heartbeatAt;

    @Column(nullable = false)
    private String bucket;

    @Column(name = "object_name", nullable = false)
    private String objectName;

    @JdbcTypeCode(SqlTypes.JSON) @Column(name = "request_header", columnDefinition = "jsonb")
    private Map<String, Object> requestHeader;

    @JdbcTypeCode(SqlTypes.JSON) @Column(name = "request_body", columnDefinition = "jsonb")
    private Map<String, Object> requestBody;

    @JdbcTypeCode(SqlTypes.JSON) @Column(name = "state_history", columnDefinition = "jsonb", nullable = false)
    private List<StateEntry> stateHistory = new ArrayList<>();

    @Column(name = "total_rows_read")     private Integer totalRowsRead;
    @Column(name = "total_rows_inserted") private Integer totalRowsInserted;
    @Column(name = "total_rows_orphaned") private Integer totalRowsOrphaned;
    @Column(name = "total_rows_failed")   private Integer totalRowsFailed;

    @Column(name = "error_message", columnDefinition = "text")
    private String errorMessage;

    protected IngestionAuditLog() {}                              // JPA

    public static IngestionAuditLog created(String bucket, String objectName,
                                            Map<String, Object> header, Map<String, Object> body) {
        var now = Instant.now();
        var job = new IngestionAuditLog();
        job.status = AuditState.CREATED;
        job.bucket = bucket;
        job.objectName = objectName;
        job.requestHeader = header;
        job.requestBody = body;
        job.requestReceivedAt = now;
        job.statusUpdatedAt = now;
        job.append(AuditState.CREATED.name(), null, now);
        return job;
    }

    public void markProcessing() {
        var now = Instant.now();
        this.status = AuditState.PROCESSING;
        this.statusUpdatedAt = now;
        this.heartbeatAt = now;                                   // liveness baseline
        append(status.name(), null, now);
    }

    public void markCompleted(IngestionResult r) {
        var now = Instant.now();
        this.status = AuditState.COMPLETED;
        this.heartbeatAt = null;
        this.totalRowsRead = r.getRowsRead();
        this.totalRowsInserted = r.getRowsInserted();
        this.totalRowsOrphaned = r.getRowsOrphaned();
        this.totalRowsFailed = r.getRowsFailed();
        this.statusUpdatedAt = now;
        append(status.name(), Map.of(
                "rows_read", r.getRowsRead(), "rows_inserted", r.getRowsInserted(),
                "rows_orphaned", r.getRowsOrphaned(), "rows_failed", r.getRowsFailed()), now);
    }

    /** Bumps the retry budget and decides RETRYABLE vs POISON. Incident notification is the caller's concern, not the entity's. */
    public void recordFailure(String error, int maxRetries, Duration cooldown) {
        var now = Instant.now();
        this.retryCount++;
        this.errorMessage = error;
        this.heartbeatAt = null;
        if (retryCount >= maxRetries) {
            this.status = AuditState.FAILURE_POISON;
        } else {
            this.status = AuditState.FAILURE_RETRYABLE;
            this.retryAfter = now.plus(cooldown);
        }
        this.statusUpdatedAt = now;
        append(status.name(), Map.of("error", error == null ? "" : error), now);
    }

    /** Audit-only sub-event. Does not touch status or heartbeat. */
    public void note(String event, Map<String, Object> data) {
        append(event, data, Instant.now());
    }

    private void append(String state, Map<String, Object> data, Instant ts) {
        var next = new ArrayList<>(stateHistory);                // new reference → Hibernate flags the JSONB dirty
        next.add(new StateEntry(state, ts, data));
        this.stateHistory = next;
    }
}
