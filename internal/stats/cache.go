// Package stats keeps a hot-path, in-memory view of per-account call totals.
//
// The durable copy of these numbers lives in Postgres; this cache exists so
// the stats endpoint does not hit the database on every read.
package stats

import "sync"

// AccountStats is a point-in-time view of one account's totals.
type AccountStats struct {
	CallCount        int64
	TotalDurationSec int64
}

// Cache holds per-account running totals.
type Cache struct {
	mu sync.RWMutex
	m  map[string]*AccountStats
}

// NewCache returns an empty cache.
func NewCache() *Cache {
	return &Cache{m: make(map[string]*AccountStats)}
}

// Restore seeds the cache with totals that are already durable in Postgres,
// replacing whatever is held for the accounts it covers.
//
// It is meant for startup, before the service begins accepting deliveries:
// applied later it would discard any calls recorded in the meantime.
func (c *Cache) Restore(totals map[string]AccountStats) {
	c.mu.Lock()
	defer c.mu.Unlock()

	for accountID, st := range totals {
		// Copy per iteration: the map holds pointers, and handing out the
		// address of the loop's own variable would alias every entry.
		seeded := st
		c.m[accountID] = &seeded
	}
}

// Get returns a snapshot of an account's totals. Unknown accounts read as zero.
func (c *Cache) Get(accountID string) AccountStats {
	c.mu.RLock()
	defer c.mu.RUnlock()

	s, ok := c.m[accountID]
	if !ok {
		return AccountStats{}
	}
	return *s
}

// Record folds one completed call into an account's running totals.
//
// Every delivery calls this from its own handler goroutine, so it takes the
// write lock: it both inserts into the map and read-modify-writes the
// counters, and neither is safe to do concurrently.
func (c *Cache) Record(accountID string, durationSec int) {
	c.mu.Lock()
	defer c.mu.Unlock()

	s, ok := c.m[accountID]
	if !ok {
		s = &AccountStats{}
		c.m[accountID] = s
	}
	s.CallCount++
	s.TotalDurationSec += int64(durationSec)
}

// Adjust moves an account's total duration without counting another call. It
// is for a call restated by a later event: the call was counted when it was
// first reported, and only its duration can still change. The delta may be
// negative if the call turned out to be shorter than first reported.
func (c *Cache) Adjust(accountID string, durationDelta int) {
	c.mu.Lock()
	defer c.mu.Unlock()

	s, ok := c.m[accountID]
	if !ok {
		// Nothing counted this account yet, so there is no call to correct.
		// Postgres remains the authority and a restart will reconcile.
		return
	}
	s.TotalDurationSec += int64(durationDelta)
}
