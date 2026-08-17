-- Deduplication of webhook deliveries hinges on the database refusing a second
-- row for an event_id that is already stored. 001 created a plain index, which
-- makes the lookup fast but permits duplicates, so the only thing standing
-- between a redelivery and a double count was application-level checking.
--
-- Replacing it with a unique index does two jobs at once: it still serves
-- lookups by event_id, and it gives INSERT ... ON CONFLICT (event_id) an
-- arbiter to conflict against.
DROP INDEX IF EXISTS idx_events_event_id;

CREATE UNIQUE INDEX IF NOT EXISTS idx_events_event_id ON events (event_id);
