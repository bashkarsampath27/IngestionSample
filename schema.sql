-- Pipeline lock: the distributed lock itself. Singleton row, CHECK guards against multi-row misuse.
CREATE TABLE ingestion_pipeline_lock (
    id           INT         PRIMARY KEY CHECK (id = 1),
    status       VARCHAR(8)  NOT NULL,            -- IDLE | ACTIVE
    owner_id     VARCHAR     NULL,                -- Kubernetes pod name (HOSTNAME)
    heartbeat_at TIMESTAMPTZ NULL
);
INSERT INTO ingestion_pipeline_lock VALUES (1, 'IDLE', NULL, NULL)
    ON CONFLICT (id) DO NOTHING;

-- Stream ordering sequence
CREATE SEQUENCE IF NOT EXISTS ingestion_stream_pos_seq START 1 INCREMENT 1;

-- Audit log / job table
CREATE TABLE ingestion_audit_log (
    id                  UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    version             BIGINT      NOT NULL DEFAULT 0,
    stream_position     BIGINT      NOT NULL DEFAULT nextval('ingestion_stream_pos_seq'),
    status              VARCHAR(32) NOT NULL DEFAULT 'CREATED',
    retry_count         INT         NOT NULL DEFAULT 0,
    retry_after         TIMESTAMPTZ NULL,
    request_received_at TIMESTAMPTZ NOT NULL,
    status_updated_at   TIMESTAMPTZ NOT NULL,
    heartbeat_at        TIMESTAMPTZ NULL,
    bucket              VARCHAR     NOT NULL,
    object_name         VARCHAR     NOT NULL,
    request_header      JSONB,
    request_body        JSONB,
    state_history       JSONB       NOT NULL DEFAULT '[]',
    total_rows_read     INT,
    total_rows_inserted INT,
    total_rows_orphaned INT,
    total_rows_failed   INT,
    error_message       TEXT
);
CREATE INDEX idx_ial_status ON ingestion_audit_log (status);
CREATE INDEX idx_ial_stream ON ingestion_audit_log (stream_position ASC)
    WHERE status NOT IN ('COMPLETED', 'ADMIN_DISMISSED');

-- DOMAIN destination
CREATE TABLE geocoded_address (
    id           UUID PRIMARY KEY,
    address_line VARCHAR,
    city         VARCHAR,
    province     VARCHAR,
    postal_code  VARCHAR,
    latitude     DOUBLE PRECISION,
    longitude    DOUBLE PRECISION
);
