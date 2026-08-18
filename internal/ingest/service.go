// Package ingest accepts call-completion webhooks and processes them.
package ingest

import (
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/convin/webhook-ingest/internal/stats"
	"github.com/convin/webhook-ingest/internal/store"
)

// recordingWork stands in for downloading and transcoding a recording.
const recordingWork = 50 * time.Millisecond

// recordingTimeout bounds how long recording processing may run. The work
// outlives the request that triggered it, so it needs a deadline of its own
// or a wedged recording would pin the goroutine indefinitely.
const recordingTimeout = 30 * time.Second

// Service ingests webhook deliveries.
type Service struct {
	store *store.Store
	cache *stats.Cache
	rdb   *redis.Client
	log   *slog.Logger

	// bg tracks recording processing started by Ingest. http.Server.Shutdown
	// drains in-flight requests, but these tasks outlive the request that
	// spawned them, so they need to be counted separately or a deploy exits
	// while they are still running.
	bg sync.WaitGroup
}

// New builds a Service.
func New(s *store.Store, c *stats.Cache, rdb *redis.Client, log *slog.Logger) *Service {
	return &Service{store: s, cache: c, rdb: rdb, log: log}
}

// Stats returns the cached totals for an account.
func (s *Service) Stats(accountID string) stats.AccountStats {
	return s.cache.Get(accountID)
}

// RestoreStats seeds the in-memory totals from the durable aggregate in
// Postgres.
//
// The cache lives in the process and starts empty, so without this every
// restart serves zeros from the stats endpoint while Postgres holds the real
// numbers — and an account only recovers once it happens to receive its next
// call. Call it before the service starts accepting deliveries.
func (s *Service) RestoreStats(ctx context.Context) error {
	durable, err := s.store.AllAccountStats(ctx)
	if err != nil {
		return err
	}

	seed := make(map[string]stats.AccountStats, len(durable))
	for accountID, st := range durable {
		seed[accountID] = stats.AccountStats{
			CallCount:        st.CallCount,
			TotalDurationSec: st.TotalDurationSec,
		}
	}
	s.cache.Restore(seed)

	s.log.Info("restored account stats from postgres", "accounts", len(seed))
	return nil
}

// Wait blocks until the background processing started by Ingest has finished,
// or until ctx is done, whichever happens first. It reports ctx.Err() if the
// deadline arrives with work still running.
//
// Callers are expected to have stopped accepting new deliveries first — Wait
// drains what is already running, it does not stop Ingest starting more.
func (s *Service) Wait(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		s.bg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Ingest stores a delivery and kicks off processing. Processing runs
// asynchronously so the provider gets a fast acknowledgement.
func (s *Service) Ingest(ctx context.Context, evt Event) error {
	payload, err := json.Marshal(evt)
	if err != nil {
		return err
	}

	rec := store.Event{
		EventID:      evt.EventID,
		CallID:       evt.CallID,
		AccountID:    evt.AccountID,
		Status:       evt.Status,
		DurationSec:  evt.DurationSec,
		RecordingURL: evt.RecordingURL,
		OccurredAt:   evt.OccurredAt,
		Payload:      payload,
	}
	// One transaction decides everything durable about this delivery. Asking
	// whether the event exists and then inserting it left a window in which
	// every concurrent redelivery saw "not present" and proceeded, so the
	// decision belongs to the unique index instead: exactly one delivery
	// commits, and the rest stop here having counted nothing.
	result, err := s.store.RecordDelivery(ctx, rec)
	if err != nil {
		return err
	}
	if !result.Recorded {
		s.log.Info("duplicate delivery ignored", "event_id", evt.EventID)
		return nil
	}

	// Only after the transaction commits, so a rolled-back delivery cannot
	// leave the in-memory totals ahead of the durable ones. The cache applies
	// exactly the movement the transaction applied, or the two copies of these
	// numbers drift apart again.
	if result.NewCall {
		s.cache.Record(rec.AccountID, result.DurationDelta)
	} else {
		s.cache.Adjust(rec.AccountID, result.DurationDelta)
	}

	// Recordings are slow to fetch, so that part does not block the provider.
	if rec.RecordingURL != "" {
		s.bg.Add(1)
		go func() {
			defer s.bg.Done()

			// net/http cancels the request context as soon as the handler
			// returns, which happens long before this work runs. Deriving
			// from it directly meant every UPDATE here was issued against an
			// already-cancelled context and refused. WithoutCancel keeps any
			// values carried on the request context while detaching it from
			// that cancellation.
			bgCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), recordingTimeout)
			defer cancel()

			if err := s.processRecording(bgCtx, rec); err != nil {
				s.log.Error("process recording", "call_id", rec.CallID, "err", err)
			}
		}()
	}

	return nil
}

// processRecording downloads and transcodes the call recording, then marks
// the call as done.
func (s *Service) processRecording(ctx context.Context, rec store.Event) error {
	// A plain sleep cannot be interrupted, so the deadline on ctx would cover
	// only the database call below and not the slow part it is meant to bound.
	// Shutdown would then block for however long the work takes regardless of
	// its budget. Waiting on the context as well makes the deadline real.
	timer := time.NewTimer(recordingWork)
	defer timer.Stop()

	select {
	case <-timer.C:
	case <-ctx.Done():
		return ctx.Err()
	}

	return s.store.MarkRecordingProcessed(ctx, rec.CallID)
}
