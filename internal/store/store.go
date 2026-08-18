// Package store persists webhook events, calls, and per-account aggregates.
package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// connectTimeout bounds the initial connection check. A Postgres that hangs
// rather than refusing would otherwise hold startup open indefinitely, and the
// service has no retry to fall back on.
const connectTimeout = 10 * time.Second

// Event is one call-completion webhook delivery.
type Event struct {
	EventID      string
	CallID       string
	AccountID    string
	Status       string
	DurationSec  int
	RecordingURL string
	OccurredAt   time.Time
	Payload      []byte
}

// Stats is the durable per-account aggregate.
type Stats struct {
	CallCount        int64
	TotalDurationSec int64
}

// DeliveryResult describes what one delivery actually changed, so callers
// holding their own copy of the totals can apply the same movement.
type DeliveryResult struct {
	// Recorded is false when the event had already been stored. Nothing was
	// written and the remaining fields carry no meaning.
	Recorded bool

	// NewCall distinguishes a call reported for the first time from one that
	// was restated by a later event and is therefore already counted.
	NewCall bool

	// DurationDelta is how far the account's total duration moved. For a
	// restatement it is the difference from the previous report, and it can be
	// negative.
	DurationDelta int
}

// Store is a Postgres-backed repository.
type Store struct {
	pool *pgxpool.Pool
}

// Statements shared between the single-statement helpers, which run on the
// pool, and RecordDelivery, which runs them inside one transaction. Keeping one
// copy of each means the two paths cannot drift apart.
const (
	insertEventIfNewSQL = `
		INSERT INTO events (event_id, call_id, account_id, payload)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (event_id) DO NOTHING
		RETURNING id`

	upsertCallSQL = `
		INSERT INTO calls (call_id, account_id, status, duration_sec, recording_url, updated_at)
		VALUES ($1, $2, $3, $4, $5, now())
		ON CONFLICT (call_id) DO UPDATE SET
		    status        = EXCLUDED.status,
		    duration_sec  = EXCLUDED.duration_sec,
		    recording_url = EXCLUDED.recording_url,
		    updated_at    = now()`

	incrementAccountStatsSQL = `
		INSERT INTO account_stats (account_id, call_count, total_duration_sec)
		VALUES ($1, 1, $2)
		ON CONFLICT (account_id) DO UPDATE SET
		    call_count         = account_stats.call_count + 1,
		    total_duration_sec = account_stats.total_duration_sec + EXCLUDED.total_duration_sec`

	// Locked so that two events restating the same call cannot both read the
	// old duration and both apply their delta against it.
	lockCallDurationSQL = `
		SELECT duration_sec FROM calls WHERE call_id = $1 FOR UPDATE`

	// Applied when a call is restated rather than reported for the first time:
	// the call was counted already, so only its duration can still move.
	adjustAccountDurationSQL = `
		UPDATE account_stats
		SET total_duration_sec = total_duration_sec + $2
		WHERE account_id = $1`
)

// New opens a connection pool bounded to maxConns.
func New(ctx context.Context, dsn string, maxConns int32) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	cfg.MaxConns = maxConns

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	pingCtx, cancel := context.WithTimeout(ctx, connectTimeout)
	defer cancel()
	if err := pool.Ping(pingCtx); err != nil {
		pool.Close()
		return nil, err
	}
	return &Store{pool: pool}, nil
}

// Pool exposes the underlying pool for tests and ad-hoc queries.
func (s *Store) Pool() *pgxpool.Pool { return s.pool }

// Close releases all pooled connections.
func (s *Store) Close() { s.pool.Close() }

// EventExists reports whether an event with this ID has already been stored.
func (s *Store) EventExists(ctx context.Context, eventID string) (bool, error) {
	var one int
	err := s.pool.QueryRow(ctx,
		`SELECT 1 FROM events WHERE event_id = $1 LIMIT 1`, eventID).Scan(&one)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// InsertEvent stores the raw delivery, leaving an already-stored event_id
// untouched.
//
// The unique index added in 002 turns a second insert of the same event_id
// into an error, where before it silently created a duplicate row. Ignoring
// the conflict keeps this idempotent for callers that only want the event on
// record. Callers that need to know whether the event was new, and that need
// the call and the aggregate updated with it, want RecordDelivery instead.
func (s *Store) InsertEvent(ctx context.Context, e Event) error {
	_, err := s.pool.Exec(ctx,
		`INSERT INTO events (event_id, call_id, account_id, payload)
		 VALUES ($1, $2, $3, $4)
		 ON CONFLICT (event_id) DO NOTHING`,
		e.EventID, e.CallID, e.AccountID, e.Payload)
	return err
}

// RecordDelivery stores the event, refreshes its call, and folds that call into
// the account aggregate as one atomic unit. It reports whether the event was
// new; a false return means it was already stored and nothing was written.
//
// The three writes share a transaction because the event row doubles as the
// deduplication record. Committed on its own, it would mark the delivery as
// handled even when a later write failed, and the provider's retry would then
// be discarded as a duplicate — losing the call for good. The record of having
// seen a delivery must not outlive the work that delivery was meant to do.
//
// Which delivery wins is decided by the unique index on event_id rather than by
// the caller: the winner gets its row back from RETURNING, and any delivery
// colliding with a stored event_id gets no rows at all.
func (s *Store) RecordDelivery(ctx context.Context, e Event) (DeliveryResult, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return DeliveryResult{}, err
	}
	// Undoes every write above unless the commit lands first, in which case
	// this rollback is a no-op.
	defer func() { _ = tx.Rollback(ctx) }()

	var id int64
	err = tx.QueryRow(ctx, insertEventIfNewSQL,
		e.EventID, e.CallID, e.AccountID, e.Payload).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return DeliveryResult{}, nil
	}
	if err != nil {
		return DeliveryResult{}, err
	}

	// A call can be described by more than one event — a correction, or a later
	// status update — and the upsert below collapses those into the single row
	// that calls.call_id allows. Counting each event would then report more
	// calls than happened, so read the call's current state first to tell a
	// first report apart from a restatement. The row lock holds until commit,
	// which serialises concurrent events for the same call.
	var previousDuration int
	restated := true
	err = tx.QueryRow(ctx, lockCallDurationSQL, e.CallID).Scan(&previousDuration)
	if errors.Is(err, pgx.ErrNoRows) {
		restated = false
	} else if err != nil {
		return DeliveryResult{}, err
	}

	if _, err := tx.Exec(ctx, upsertCallSQL,
		e.CallID, e.AccountID, e.Status, e.DurationSec, e.RecordingURL); err != nil {
		return DeliveryResult{}, err
	}

	result := DeliveryResult{Recorded: true, NewCall: !restated, DurationDelta: e.DurationSec}

	if restated {
		// Already counted as a call. Move the total by the difference so the
		// aggregate reflects the latest duration rather than the sum of every
		// version of it.
		result.DurationDelta = e.DurationSec - previousDuration
		if _, err := tx.Exec(ctx, adjustAccountDurationSQL,
			e.AccountID, result.DurationDelta); err != nil {
			return DeliveryResult{}, err
		}
	} else if _, err := tx.Exec(ctx, incrementAccountStatsSQL, e.AccountID, e.DurationSec); err != nil {
		return DeliveryResult{}, err
	}

	if err := tx.Commit(ctx); err != nil {
		return DeliveryResult{}, err
	}
	return result, nil
}

// UpsertCall creates or refreshes the call record for this event.
func (s *Store) UpsertCall(ctx context.Context, e Event) error {
	_, err := s.pool.Exec(ctx, upsertCallSQL,
		e.CallID, e.AccountID, e.Status, e.DurationSec, e.RecordingURL)
	return err
}

// MarkRecordingProcessed flags the call's recording as handled.
//
// Matching no row is reported as an error rather than passing silently: the
// call is written before processing is ever started, so a miss means the row
// disappeared underneath us, not that there was nothing to do.
func (s *Store) MarkRecordingProcessed(ctx context.Context, callID string) error {
	tag, err := s.pool.Exec(ctx,
		`UPDATE calls SET recording_processed = TRUE, updated_at = now()
		 WHERE call_id = $1`, callID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("no call with id %q", callID)
	}
	return nil
}

// IncrementAccountStats folds one completed call into the durable aggregate.
func (s *Store) IncrementAccountStats(ctx context.Context, accountID string, durationSec int) error {
	_, err := s.pool.Exec(ctx, incrementAccountStatsSQL, accountID, durationSec)
	return err
}

// AllAccountStats reads every durable per-account aggregate, keyed by account.
// It exists to seed the in-memory cache at startup.
func (s *Store) AllAccountStats(ctx context.Context) (map[string]Stats, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT account_id, call_count, total_duration_sec FROM account_stats`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make(map[string]Stats)
	for rows.Next() {
		var accountID string
		var st Stats
		if err := rows.Scan(&accountID, &st.CallCount, &st.TotalDurationSec); err != nil {
			return nil, err
		}
		out[accountID] = st
	}
	return out, rows.Err()
}

// AccountStats reads the durable aggregate. A missing account reads as zero.
func (s *Store) AccountStats(ctx context.Context, accountID string) (Stats, error) {
	var st Stats
	err := s.pool.QueryRow(ctx,
		`SELECT call_count, total_duration_sec FROM account_stats WHERE account_id = $1`,
		accountID).Scan(&st.CallCount, &st.TotalDurationSec)
	if errors.Is(err, pgx.ErrNoRows) {
		return Stats{}, nil
	}
	if err != nil {
		return Stats{}, err
	}
	return st, nil
}
