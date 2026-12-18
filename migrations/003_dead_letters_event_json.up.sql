-- jsonb can't hold \u0000, one of the main reasons an event is rejected in the
-- first place. json keeps the text exactly as it was queued.
ALTER TABLE dead_letters ALTER COLUMN event TYPE json USING event::json;
