package stats_test

import (
	"sync"
	"testing"

	"github.com/convin/webhook-ingest/internal/stats"
)

func TestCacheRecordAccumulates(t *testing.T) {
	c := stats.NewCache()

	c.Record("acc_1", 30)
	c.Record("acc_1", 12)
	c.Record("acc_2", 5)

	got := c.Get("acc_1")
	if got.CallCount != 2 || got.TotalDurationSec != 42 {
		t.Fatalf("acc_1: got %+v, want CallCount=2 TotalDurationSec=42", got)
	}

	other := c.Get("acc_2")
	if other.CallCount != 1 || other.TotalDurationSec != 5 {
		t.Fatalf("acc_2: got %+v, want CallCount=1 TotalDurationSec=5", other)
	}
}

func TestCacheGetUnknownAccountIsZero(t *testing.T) {
	c := stats.NewCache()
	if got := c.Get("nobody"); got.CallCount != 0 || got.TotalDurationSec != 0 {
		t.Fatalf("got %+v, want zero value", got)
	}
}

// TestCacheRecordIsSafeUnderConcurrency records into one account from many
// goroutines at once.
//
// Get takes a read lock but Record takes no lock at all, so the counter
// updates are plain read-modify-write on shared memory. Two goroutines that
// read the same CallCount before either writes it back produce one increment
// where there should have been two, and the account's totals come up short.
//
// Every webhook delivery calls Record from its own handler goroutine, so this
// is the cache's normal operating condition rather than an edge case.
func TestCacheRecordIsSafeUnderConcurrency(t *testing.T) {
	c := stats.NewCache()

	const (
		accountID  = "acc_concurrent"
		goroutines = 50
		perG       = 200
		calls      = goroutines * perG
	)

	// Seeding the account up front means the goroutines contend over the
	// counter update and not over inserting the map entry. Racing inserts
	// abort the process with a fatal "concurrent map writes" — the same
	// defect, but it kills the run instead of reporting a usable failure.
	c.Record(accountID, 0)

	var wg sync.WaitGroup
	start := make(chan struct{})

	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for j := 0; j < perG; j++ {
				c.Record(accountID, 1)
			}
		}()
	}

	close(start)
	wg.Wait()

	got := c.Get(accountID)
	if got.CallCount != calls+1 {
		t.Errorf("CallCount is %d, want %d", got.CallCount, calls+1)
	}
	if got.TotalDurationSec != calls {
		t.Errorf("TotalDurationSec is %d, want %d", got.TotalDurationSec, calls)
	}
}
