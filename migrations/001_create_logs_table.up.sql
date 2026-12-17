CREATE TABLE logs (
    id              uuid         PRIMARY KEY,
    service_name    varchar(100) NOT NULL,
    severity        varchar(20)  NOT NULL
        CHECK (severity IN ('DEBUG', 'INFO', 'WARNING', 'ERROR', 'FATAL')),
    message         text         NOT NULL,
    metadata        jsonb        NOT NULL DEFAULT '{}'::jsonb,
    event_timestamp timestamptz  NOT NULL,
    ingested_at     timestamptz  NOT NULL
);

-- Filter by service (and severity) over a time range: the main query.
-- It also serves queries on service_name alone, so that needs no index of its own.
CREATE INDEX idx_logs_svc_sev_ts ON logs (service_name, severity, event_timestamp DESC);

-- Filter by severity across all services ("every ERROR today").
CREATE INDEX idx_logs_sev_ts ON logs (severity, event_timestamp DESC);

-- Time range with no other filter.
CREATE INDEX idx_logs_event_ts ON logs (event_timestamp DESC);

-- Ingestion lag and retention jobs.
CREATE INDEX idx_logs_ingested ON logs (ingested_at);
