package com.raven.ingestion;

import lombok.RequiredArgsConstructor;
import lombok.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/ingestion")
@RequiredArgsConstructor
public class IngestionController {

    private final IngestionTx tx;

    /** DOMAIN: event-source parsing. Always 200 — register and return; the scheduler does the work. */
    @PostMapping
    public ResponseEntity<Void> ingest(@RequestHeader Map<String, String> headers,
                                       @RequestBody Map<String, Object> event) {
        String bucket = (String) event.get("bucket");             // adapt to CloudEvent / GCS notification / SQS
        String objectName = (String) event.get("name");
        tx.register(bucket, objectName, new HashMap<>(headers), event);
        return ResponseEntity.ok().build();
    }

    /** FAILURE_POISON -> CREATED, optionally swapping the source file (B -> B'). stream_position preserved. */
    @PostMapping("/admin/{id}/reset")
    public ResponseEntity<Void> reset(@PathVariable UUID id,
                                      @RequestBody(required = false) ResetRequest body) {
        boolean applied = tx.adminReset(id,
                body == null ? null : body.getBucket(),
                body == null ? null : body.getObjectName());
        return applied ? ResponseEntity.ok().build() : ResponseEntity.status(409).build();
    }

    /** FAILURE_POISON -> ADMIN_DISMISSED. No retry. */
    @PostMapping("/admin/{id}/dismiss")
    public ResponseEntity<Void> dismiss(@PathVariable UUID id) {
        return tx.adminDismiss(id) ? ResponseEntity.ok().build() : ResponseEntity.status(409).build();
    }

    @Value
    public static class ResetRequest {
        String bucket;
        String objectName;
    }
}
