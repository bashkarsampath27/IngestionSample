package com.raven.ingestion;

import lombok.Value;

@Value
public class IngestionResult {
    int rowsRead;
    int rowsInserted;
    int rowsOrphaned;
    int rowsFailed;
}
