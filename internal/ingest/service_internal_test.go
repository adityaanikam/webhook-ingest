package ingest

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/convin/webhook-ingest/internal/store"
)

// TestProcessRecordingStopsWhenContextIsDone checks that the deadline its
// caller sets actually bounds the work.
//
// The slow part was a plain time.Sleep, which nothing can interrupt, so the
// context only ever governed the database call after it. A shutdown that had
// run out of budget still waited for every recording to finish on its own,
// which made the timeout around this call decorative.
func TestProcessRecordingStopsWhenContextIsDone(t *testing.T) {
	// store is deliberately left nil: a correct implementation gives up before
	// it ever reaches the database.
	s := &Service{log: slog.New(slog.NewTextHandler(io.Discard, nil))}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	start := time.Now()
	err := s.processRecording(ctx, store.Event{CallID: "call_cancelled"})
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("expected an error when the context is already done")
	}
	if elapsed >= recordingWork {
		t.Fatalf("returned after %v, want to give up before the %v of work", elapsed, recordingWork)
	}
}
