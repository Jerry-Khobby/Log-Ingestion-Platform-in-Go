DROP INDEX idx_logs_svc_sev_ts;
DROP INDEX idx_logs_svc_ts;
DROP INDEX idx_logs_sev_ts;
DROP INDEX idx_logs_event_ts;

CREATE INDEX idx_logs_svc_sev_ts ON logs (service_name, severity, event_timestamp DESC);
CREATE INDEX idx_logs_sev_ts ON logs (severity, event_timestamp DESC);
CREATE INDEX idx_logs_event_ts ON logs (event_timestamp DESC);
