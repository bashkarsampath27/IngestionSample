package com.raven.ingestion;

import jakarta.persistence.EntityManager;
import jakarta.persistence.PersistenceContext;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;

/**
 * The lock table IS the distributed lock. No entity, no Hibernate lifecycle — four native UPDATEs.
 * tryAcquire's WHERE status='IDLE' is a DB-level compare-and-set. Heartbeat/release scope to owner_id,
 * which makes a stale (paused) pod's writes harmless: 0 rows, silent no-op. Split-brain eliminated.
 * Each method is its own short transaction so an acquired lock is immediately visible to other pods.
 */
@Repository
public class PipelineLockRepository {

    @PersistenceContext
    private EntityManager em;

    @Transactional
    public int tryAcquire(String podId) {
        return em.createNativeQuery("""
                UPDATE ingestion_pipeline_lock
                   SET status = 'ACTIVE', owner_id = :pod, heartbeat_at = now()
                 WHERE id = 1 AND status = 'IDLE'
                """)
                .setParameter("pod", podId)
                .executeUpdate();                       // 1 = acquired, 0 = lost the race
    }

    @Transactional
    public void renewHeartbeat(String podId) {
        em.createNativeQuery("""
                UPDATE ingestion_pipeline_lock SET heartbeat_at = now()
                 WHERE id = 1 AND owner_id = :pod
                """)
                .setParameter("pod", podId)
                .executeUpdate();
    }

    @Transactional
    public void release(String podId) {
        em.createNativeQuery("""
                UPDATE ingestion_pipeline_lock
                   SET status = 'IDLE', owner_id = NULL, heartbeat_at = NULL
                 WHERE id = 1 AND owner_id = :pod
                """)
                .setParameter("pod", podId)
                .executeUpdate();
    }

    @Transactional
    public void resetStaleLock(Instant staleBefore) {
        em.createNativeQuery("""
                UPDATE ingestion_pipeline_lock
                   SET status = 'IDLE', owner_id = NULL, heartbeat_at = NULL
                 WHERE status = 'ACTIVE' AND heartbeat_at < :t
                """)
                .setParameter("t", staleBefore)
                .executeUpdate();
    }
}
