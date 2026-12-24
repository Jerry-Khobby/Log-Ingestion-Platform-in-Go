-- Indexes for keyset (cursor) pagination. Every list query sorts by
-- event_timestamp DESC, id DESC and pages with (event_timestamp, id) < cursor,
-- so each index ends in both columns. Postgres then reads exactly one page
-- from the index, with no sort step.
--
-- Checked with EXPLAIN ANALYZE on 2 million rows: every filter combination
-- becomes an Index Scan that reads only the rows it returns.
--
-- On a large live table, build these with CREATE INDEX CONCURRENTLY by hand
-- first: a plain CREATE INDEX blocks inserts while it runs.

DROP INDEX idx_logs_svc_sev_ts;
DROP INDEX idx_logs_sev_ts;
DROP INDEX idx_logs_event_ts;

-- Service and severity: "payment-service errors".
CREATE INDEX idx_logs_svc_sev_ts ON logs (service_name, severity, event_timestamp DESC, id DESC);

-- Service alone. Without it, a quiet service's events are found by walking
-- the whole time index.
CREATE INDEX idx_logs_svc_ts ON logs (service_name, event_timestamp DESC, id DESC);

-- Severity across all services: "every ERROR today".
CREATE INDEX idx_logs_sev_ts ON logs (severity, event_timestamp DESC, id DESC);

-- No filter, or only a time range.
CREATE INDEX idx_logs_event_ts ON logs (event_timestamp DESC, id DESC);
