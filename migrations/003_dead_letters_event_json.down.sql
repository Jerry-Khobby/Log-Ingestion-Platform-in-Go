-- Fails if a stored event contains \u0000, which jsonb can't represent.
ALTER TABLE dead_letters ALTER COLUMN event TYPE jsonb USING event::jsonb;
