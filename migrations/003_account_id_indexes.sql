-- Both tables are routinely read and cleaned by account: the startup stats
-- restore reads every aggregate, and removing an account's data touches all
-- three tables. account_stats has account_id as its primary key and is already
-- indexed; events and calls were sequential scans.
CREATE INDEX IF NOT EXISTS idx_events_account_id ON events (account_id);
CREATE INDEX IF NOT EXISTS idx_calls_account_id ON calls (account_id);
