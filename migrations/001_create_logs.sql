CREATE TABLE IF NOT EXISTS logs (
    id              uuid         PRIMARY KEY,
    service_name    varchar(100) NOT NULL,
    severity        varchar(20)  NOT NULL,
    message         text         NOT NULL,
    metadata        jsonb        NOT NULL DEFAULT '{}'::jsonb,
    event_timestamp timestamptz  NOT NULL,
    ingested_at     timestamptz  NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_logs_service_time ON logs (service_name, event_timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_logs_time         ON logs (event_timestamp DESC);