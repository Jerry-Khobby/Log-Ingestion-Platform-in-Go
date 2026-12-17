-- Events that could not be saved, kept so they can be inspected and replayed.
CREATE TABLE dead_letters (
    id         bigserial   PRIMARY KEY,
    failed_at  timestamptz NOT NULL DEFAULT now(),
    error_code text        NOT NULL, -- Postgres SQLSTATE, e.g. 22P05
    error      text        NOT NULL,
    event      jsonb       NOT NULL  -- the full event as it was queued
);
