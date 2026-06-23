package com.raven.ingestion;

/** Every value the status column can hold. Audit-trail-only markers (e.g. GCS_FETCHED) are plain strings, not states. */
public enum AuditState {
    CREATED, PROCESSING, FAILURE_RETRYABLE, FAILURE_POISON, STUCK_RELEASED, COMPLETED, ADMIN_DISMISSED
}
