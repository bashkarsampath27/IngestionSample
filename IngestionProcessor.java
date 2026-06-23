package com.raven.ingestion;

import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/** DOMAIN: turns a downloaded CSV into geocoded rows, persisting + heart-beating one batch at a time. */
@Service
@RequiredArgsConstructor
public class IngestionProcessor {

    private final IngestionTx tx;

    @Value("${ingestion.batch-size:2500}")
    private int batchSize;

    public IngestionResult process(byte[] csv, Map<String, double[]> centroids, UUID jobId) {
        int read = 0, inserted = 0, orphaned = 0, failed = 0;
        var batch = new ArrayList<GeocodedAddress>(batchSize);

        try (var reader = new BufferedReader(
                new InputStreamReader(new ByteArrayInputStream(csv), StandardCharsets.UTF_8))) {
            reader.readLine();                                       // header
            for (String line; (line = reader.readLine()) != null; ) {
                read++;
                try {
                    var cols = line.split(",", -1);
                    var addr = GeocodedAddress.of(cols[0], cols[1], cols[2], cols[3]);
                    var centroid = centroids.get(addr.getPostalCode());
                    if (centroid == null) { orphaned++; continue; } // no postal match → orphaned, not failed
                    addr.locate(centroid[0], centroid[1]);
                    batch.add(addr);
                    inserted++;
                } catch (RuntimeException badRow) {
                    failed++;                                        // skip the poison row, keep draining the file
                }
                if (batch.size() >= batchSize) flush(batch, jobId);
            }
            if (!batch.isEmpty()) flush(batch, jobId);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return new IngestionResult(read, inserted, orphaned, failed);
    }

    private void flush(List<GeocodedAddress> batch, UUID jobId) {
        tx.saveBatch(batch);     // domain rows committed in their own tx
        tx.heartbeat(jobId);     // liveness committed independently — survives a later batch rollback
        batch.clear();
    }
}
