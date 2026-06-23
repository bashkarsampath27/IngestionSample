package com.raven.ingestion;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

@Repository
public interface IngestionAuditLogRepository extends JpaRepository<IngestionAuditLog, UUID> {

    boolean existsByStatus(AuditState status);                   // FAILURE_POISON halt check

    /** Lowest non-terminal stream_position, returned only if it is claimable right now (not in cooldown). */
    @Query(value = """
            WITH next_position AS (
                SELECT MIN(stream_position) AS pos
                  FROM ingestion_audit_log
                 WHERE status NOT IN ('COMPLETED', 'ADMIN_DISMISSED')
            )
            SELECT a.* FROM ingestion_audit_log a
              JOIN next_position n ON a.stream_position = n.pos
             WHERE a.status IN ('CREATED', 'FAILURE_RETRYABLE', 'STUCK_RELEASED')
               AND (a.retry_after IS NULL OR a.retry_after <= now())
            """, nativeQuery = true)
    Optional<IngestionAuditLog> findNextEligible();

    @Modifying @Transactional
    @Query(value = "UPDATE ingestion_audit_log SET heartbeat_at = now() WHERE id = :id", nativeQuery = true)
    void touchHeartbeat(@Param("id") UUID id);

    @Modifying @Transactional
    @Query(value = """
            UPDATE ingestion_audit_log
               SET status = 'STUCK_RELEASED', status_updated_at = now(), heartbeat_at = NULL
             WHERE status = 'PROCESSING' AND heartbeat_at IS NOT NULL AND heartbeat_at < :t
            """, nativeQuery = true)
    void releaseStuckProcessing(@Param("t") Instant t);

    /** SQL-level status guard makes admin actions atomic against concurrent operators and stale UI submissions. */
    @Modifying @Transactional
    @Query(value = """
            UPDATE ingestion_audit_log
               SET status = 'CREATED', retry_count = 0, retry_after = NULL,
                   bucket      = COALESCE(:bucket, bucket),
                   object_name = COALESCE(:object, object_name),
                   status_updated_at = now(),
                   state_history = state_history || jsonb_build_object('state', 'ADMIN_RESET', 'timestamp', now())
             WHERE id = :id AND status = 'FAILURE_POISON'
            """, nativeQuery = true)
    int adminReset(@Param("id") UUID id, @Param("bucket") String bucket, @Param("object") String object);

    @Modifying @Transactional
    @Query(value = """
            UPDATE ingestion_audit_log
               SET status = 'ADMIN_DISMISSED', status_updated_at = now(),
                   state_history = state_history || jsonb_build_object('state', 'ADMIN_DISMISSED', 'timestamp', now())
             WHERE id = :id AND status = 'FAILURE_POISON'
            """, nativeQuery = true)
    int adminDismiss(@Param("id") UUID id);
}
