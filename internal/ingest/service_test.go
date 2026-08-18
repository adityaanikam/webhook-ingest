package ingest_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/convin/webhook-ingest/internal/ingest"
	"github.com/convin/webhook-ingest/internal/testutil"
)

// eventJSON builds a well-formed call-completion payload.
func eventJSON(eventID, callID, accountID string) string {
	return fmt.Sprintf(`{
	  "event_id":      %q,
	  "call_id":       %q,
	  "account_id":    %q,
	  "status":        "completed",
	  "duration_sec":  143,
	  "recording_url": "https://recordings.example.com/%s.wav",
	  "occurred_at":   "2026-08-13T09:12:00Z"
	}`, eventID, callID, accountID, callID)
}

func post(t *testing.T, url, body string) *http.Response {
	t.Helper()
	resp, err := http.Post(url, "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	return resp
}

func TestWebhookStoresEventAndCall(t *testing.T) {
	srv, st := testutil.NewServer(t)
	eventID, callID, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	body := eventJSON(eventID, callID, accountID)
	if resp := post(t, srv.URL+"/webhooks/calls", body); resp.StatusCode != http.StatusOK {
		t.Fatalf("got %d, want 200", resp.StatusCode)
	}

	exists, err := st.EventExists(ctx, eventID)
	if err != nil {
		t.Fatalf("EventExists: %v", err)
	}
	if !exists {
		t.Fatal("expected the event to be stored")
	}

	var gotAccount string
	row := st.Pool().QueryRow(ctx, `SELECT account_id FROM calls WHERE call_id = $1`, callID)
	if err := row.Scan(&gotAccount); err != nil {
		t.Fatalf("expected a call record for %s: %v", callID, err)
	}
	if gotAccount != accountID {
		t.Fatalf("call belongs to %q, want %q", gotAccount, accountID)
	}
}

func TestDuplicateDeliveryIsIgnored(t *testing.T) {
	srv, st := testutil.NewServer(t)
	eventID, callID, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	body := eventJSON(eventID, callID, accountID)
	for i := 0; i < 3; i++ {
		if resp := post(t, srv.URL+"/webhooks/calls", body); resp.StatusCode != http.StatusOK {
			t.Fatalf("delivery %d: got %d, want 200", i, resp.StatusCode)
		}
	}

	var n int
	row := st.Pool().QueryRow(ctx, `SELECT count(*) FROM events WHERE event_id = $1`, eventID)
	if err := row.Scan(&n); err != nil {
		t.Fatalf("scan: %v", err)
	}
	if n != 1 {
		t.Fatalf("stored %d copies of %s, want 1", n, eventID)
	}
}

// TestRestoreStatsSurvivesRestart covers the gap between the two copies of the
// same numbers: the durable aggregate in Postgres and the in-memory cache the
// stats endpoint actually reads.
//
// The cache belongs to the process and starts empty, so a fresh Service reports
// zeros for accounts Postgres knows all about. A second Service built against
// the same database stands in for the process after a deploy.
func TestRestoreStatsSurvivesRestart(t *testing.T) {
	svc, st := testutil.NewService(t)
	eventID, callID, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	evt := ingest.Event{
		EventID:     eventID,
		CallID:      callID,
		AccountID:   accountID,
		Status:      "completed",
		DurationSec: 143,
		OccurredAt:  time.Now().UTC(),
	}
	if err := svc.Ingest(ctx, evt); err != nil {
		t.Fatalf("Ingest: %v", err)
	}

	restarted, _ := testutil.NewService(t)

	// The state the old code shipped in, and the reason the endpoint went
	// quiet after every deploy.
	if got := restarted.Stats(accountID); got.CallCount != 0 {
		t.Fatalf("a cold cache reported %+v, want zero before restoring", got)
	}

	if err := restarted.RestoreStats(ctx); err != nil {
		t.Fatalf("RestoreStats: %v", err)
	}

	got := restarted.Stats(accountID)
	if got.CallCount != 1 || got.TotalDurationSec != 143 {
		t.Fatalf("after restore: got %+v, want CallCount=1 TotalDurationSec=143", got)
	}
}

// TestFailedIngestDoesNotBlockRetry pins the invariant that makes retrying safe.
//
// Ingestion performs three writes: record the event, refresh the call, fold the
// call into the account aggregate. Run as independent statements, a failure in
// a later one leaves the event row already committed — so the delivery is
// marked as seen while its stats were never applied. The provider retries, the
// unique index deduplicates the retry as an event it has already handled, and
// the call is lost permanently with a 500 as its only trace.
//
// Deduplicating on the event row is what makes this sharp: the record of having
// seen a delivery must not outlive the work that delivery was supposed to do.
//
// calls.duration_sec is an INT, and Validate only rejects negatives, so a
// duration past int32 passes validation and fails at the call upsert. It stands
// in here for any mid-ingest failure.
func TestFailedIngestDoesNotBlockRetry(t *testing.T) {
	srv, st := testutil.NewServer(t)
	eventID, callID, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	overflows := fmt.Sprintf(`{
	  "event_id":      %q,
	  "call_id":       %q,
	  "account_id":    %q,
	  "status":        "completed",
	  "duration_sec":  3000000000,
	  "recording_url": "https://recordings.example.com/%s.wav",
	  "occurred_at":   "2026-08-13T09:12:00Z"
	}`, eventID, callID, accountID, callID)

	if resp := post(t, srv.URL+"/webhooks/calls", overflows); resp.StatusCode != http.StatusInternalServerError {
		t.Fatalf("got %d, want 500", resp.StatusCode)
	}

	var stored int
	row := st.Pool().QueryRow(ctx, `SELECT count(*) FROM events WHERE event_id = $1`, eventID)
	if err := row.Scan(&stored); err != nil {
		t.Fatalf("scan events: %v", err)
	}
	if stored != 0 {
		t.Fatalf("the failed delivery left %d event rows behind, want 0", stored)
	}

	// The provider retries after the 500. Nothing from the failed attempt may
	// stand in the way of that retry being counted.
	if resp := post(t, srv.URL+"/webhooks/calls", eventJSON(eventID, callID, accountID)); resp.StatusCode != http.StatusOK {
		t.Fatalf("retry: got %d, want 200", resp.StatusCode)
	}

	got, err := st.AccountStats(ctx, accountID)
	if err != nil {
		t.Fatalf("AccountStats: %v", err)
	}
	if got.CallCount != 1 || got.TotalDurationSec != 143 {
		t.Fatalf("after retry: got %+v, want CallCount=1 TotalDurationSec=143", got)
	}
}

// TestWaitDrainsBackgroundWork pins down what shutdown has to guarantee.
//
// Ingest starts recording processing in a goroutine that outlives the request
// it came from. http.Server.Shutdown drains in-flight requests and returns,
// so a process that exits at that point walks straight through this work —
// which is what made in-flight recordings vanish on every deploy.
//
// Wait is the drain that closes that gap, and the assertion below deliberately
// does not poll: if the flag is not already set the moment Wait returns, then
// Wait has not done its job.
func TestWaitDrainsBackgroundWork(t *testing.T) {
	svc, st := testutil.NewService(t)
	eventID, callID, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	evt := ingest.Event{
		EventID:      eventID,
		CallID:       callID,
		AccountID:    accountID,
		Status:       "completed",
		DurationSec:  143,
		RecordingURL: "https://recordings.example.com/" + callID + ".wav",
		OccurredAt:   time.Now().UTC(),
	}
	if err := svc.Ingest(ctx, evt); err != nil {
		t.Fatalf("Ingest: %v", err)
	}

	// Stands in for what main does on SIGTERM once the HTTP server has
	// stopped accepting connections.
	waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := svc.Wait(waitCtx); err != nil {
		t.Fatalf("Wait: %v", err)
	}

	var processed bool
	row := st.Pool().QueryRow(ctx,
		`SELECT recording_processed FROM calls WHERE call_id = $1`, callID)
	if err := row.Scan(&processed); err != nil {
		t.Fatalf("scan: %v", err)
	}
	if !processed {
		t.Fatal("Wait returned while recording processing was still running")
	}
}

// TestRecordingIsMarkedProcessed checks that the asynchronous half of
// ingestion actually finishes.
//
// Ingest hands processRecording the request context, which net/http cancels
// the moment the handler returns. The goroutine then sleeps past that point
// and issues its UPDATE against a context that is already cancelled, so the
// query is refused and recording_processed stays false. The returned error
// goes nowhere, which is why the failure never appeared in the logs either.
func TestRecordingIsMarkedProcessed(t *testing.T) {
	srv, st := testutil.NewServer(t)
	eventID, callID, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	body := eventJSON(eventID, callID, accountID)
	if resp := post(t, srv.URL+"/webhooks/calls", body); resp.StatusCode != http.StatusOK {
		t.Fatalf("got %d, want 200", resp.StatusCode)
	}

	// The work is deliberately off the request path, so the flag is not
	// expected to be set the instant the response arrives. Poll for it
	// instead of sleeping for a fixed guess at how long it should take.
	deadline := time.Now().Add(5 * time.Second)
	for {
		var processed bool
		row := st.Pool().QueryRow(ctx,
			`SELECT recording_processed FROM calls WHERE call_id = $1`, callID)
		if err := row.Scan(&processed); err != nil {
			t.Fatalf("scan: %v", err)
		}
		if processed {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("recording for %s was never marked processed", callID)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestConcurrentRedeliveriesCountOnce covers the case the sequential
// duplicate test above cannot reach.
//
// Ingest checks whether an event exists and then inserts it as two separate
// statements. Deliveries arriving one after another are fine: the second one
// sees the first one's row. Deliveries arriving together are not — they all
// run the existence check before any of them has inserted, every check comes
// back false, and each goroutine goes on to insert a row and increment the
// account aggregate.
//
// The provider retries on any non-2xx and occasionally redelivers after a 200,
// so overlapping deliveries of one event_id are expected in production, not
// exotic.
func TestConcurrentRedeliveriesCountOnce(t *testing.T) {
	srv, st := testutil.NewServer(t)
	eventID, callID, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	const deliveries = 50
	body := eventJSON(eventID, callID, accountID)

	// Every goroutine blocks on start so the deliveries overlap as tightly as
	// possible rather than trickling out as they are spawned.
	var wg sync.WaitGroup
	start := make(chan struct{})
	errs := make(chan error, deliveries)

	for i := 0; i < deliveries; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start

			resp, err := http.Post(srv.URL+"/webhooks/calls", "application/json", strings.NewReader(body))
			if err != nil {
				errs <- err
				return
			}
			defer func() { _ = resp.Body.Close() }()
			if resp.StatusCode != http.StatusOK {
				errs <- fmt.Errorf("got %d, want 200", resp.StatusCode)
			}
		}()
	}

	close(start)
	wg.Wait()
	close(errs)

	for err := range errs {
		t.Fatalf("delivery: %v", err)
	}

	var stored int
	row := st.Pool().QueryRow(ctx, `SELECT count(*) FROM events WHERE event_id = $1`, eventID)
	if err := row.Scan(&stored); err != nil {
		t.Fatalf("scan events: %v", err)
	}
	if stored != 1 {
		t.Errorf("stored %d copies of %s, want 1", stored, eventID)
	}

	got, err := st.AccountStats(ctx, accountID)
	if err != nil {
		t.Fatalf("AccountStats: %v", err)
	}
	if got.CallCount != 1 {
		t.Errorf("account call_count is %d, want 1", got.CallCount)
	}
	if got.TotalDurationSec != 143 {
		t.Errorf("account total_duration_sec is %d, want 143", got.TotalDurationSec)
	}
}

// TestRestatedCallIsCountedOnce covers a call that the provider reports more
// than once under different event ids — a correction, or a later status update.
//
// calls.call_id is the primary key and the call upsert replaces the row, so the
// calls table holds one row however many events describe it. The account
// aggregate was incremented per event regardless, so a single call restated
// once was reported as two calls and its two durations were added together.
// That is the "counts drifting higher than the actual number of calls" in the
// ops report, and it is a separate cause from the redelivery race.
//
// Deduplication does not help here: these are genuinely different events, each
// carrying real information. The second one restates the call rather than
// repeating it.
func TestRestatedCallIsCountedOnce(t *testing.T) {
	srv, st := testutil.NewServer(t)
	eventID, callID, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	event := func(suffix string, durationSec int) string {
		return fmt.Sprintf(`{
		  "event_id":      %q,
		  "call_id":       %q,
		  "account_id":    %q,
		  "status":        "completed",
		  "duration_sec":  %d,
		  "occurred_at":   "2026-08-13T09:12:00Z"
		}`, eventID+suffix, callID, accountID, durationSec)
	}

	if resp := post(t, srv.URL+"/webhooks/calls", event("_a", 100)); resp.StatusCode != http.StatusOK {
		t.Fatalf("first report: got %d, want 200", resp.StatusCode)
	}
	if resp := post(t, srv.URL+"/webhooks/calls", event("_b", 120)); resp.StatusCode != http.StatusOK {
		t.Fatalf("restatement: got %d, want 200", resp.StatusCode)
	}

	// Both events are genuinely new, so both belong in the events table.
	var events int
	row := st.Pool().QueryRow(ctx, `SELECT count(*) FROM events WHERE account_id = $1`, accountID)
	if err := row.Scan(&events); err != nil {
		t.Fatalf("scan events: %v", err)
	}
	if events != 2 {
		t.Errorf("stored %d events, want 2", events)
	}

	// One call happened, and it lasted as long as the latest report says.
	var calls int
	row = st.Pool().QueryRow(ctx, `SELECT count(*) FROM calls WHERE account_id = $1`, accountID)
	if err := row.Scan(&calls); err != nil {
		t.Fatalf("scan calls: %v", err)
	}
	if calls != 1 {
		t.Errorf("stored %d calls, want 1", calls)
	}

	got, err := st.AccountStats(ctx, accountID)
	if err != nil {
		t.Fatalf("AccountStats: %v", err)
	}
	if got.CallCount != 1 {
		t.Errorf("account call_count is %d, want 1", got.CallCount)
	}
	if got.TotalDurationSec != 120 {
		t.Errorf("account total_duration_sec is %d, want 120", got.TotalDurationSec)
	}

	// The endpoint serves the in-memory cache rather than the table above, so
	// the two copies have to have moved by the same amount. A restatement that
	// updated only one of them would leave them disagreeing until a restart.
	resp, err := http.Get(srv.URL + "/accounts/" + accountID + "/stats")
	if err != nil {
		t.Fatalf("get stats: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()

	var cached struct {
		CallCount        int64 `json:"call_count"`
		TotalDurationSec int64 `json:"total_duration_sec"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&cached); err != nil {
		t.Fatalf("decode stats: %v", err)
	}
	if cached.CallCount != got.CallCount || cached.TotalDurationSec != got.TotalDurationSec {
		t.Errorf("endpoint reports %+v, but the durable aggregate holds %+v", cached, got)
	}
}
