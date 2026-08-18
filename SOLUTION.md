# Solution

## What was broken

Eight defects. Four of them are in the ops report; four were sitting behind
those, found by testing the fixes against the running service rather than
stopping once the reported symptoms went quiet.

**Duplicate records and inflated counts.** `Ingest` called `EventExists` and then
`InsertEvent` as two separate statements. Sequential redeliveries were fine — the
second one saw the first one's row. Concurrent ones were not: they all ran the
check before any of them had inserted, every check came back false, and each one
went on to insert a row and increment the account aggregate. Firing 50
simultaneous deliveries of one `event_id` at the old code stored 36 of them.
Nothing in the schema stopped it either: `001_init.sql` created a plain index on
`events.event_id`, not a unique one.

**Counts drifting on their own.** `Cache.Record` took no lock at all, while `Get`
took a read lock. Two goroutines that read `CallCount` before either writes it
back produce one increment where there should have been two. 50 goroutines doing
200 calls each landed on 7069 instead of 10001. The race detector points at
`cache.go:45` and `:46`. `Record` also inserts into the map, so concurrent first
writes for a new account can abort the process outright with `concurrent map
writes`.

**Recordings never marked, nothing in the logs.** The goroutine was handed
`r.Context()`. net/http cancels that when the handler returns, roughly 50ms
before the goroutine wakes up and issues its `UPDATE`, so pgx refused the query
every single time. The error went into `// TODO: handle`, which is why none of
this ever surfaced.

**In-flight work lost on deploy.** Those goroutines were never tracked.
`srv.Shutdown` drains in-flight requests and returns, and the process then exited
straight through recording work that was still running.

**Partial writes poisoning retries.** The event insert, call upsert and stats
increment ran as three independent statements. If a later one failed, the event
row had already committed, so the delivery was on record as handled while its
stats were never applied. Fixing deduplication made this sharper rather than
safer: the provider's retry now gets discarded as a duplicate and the call is
lost for good, with a 500 as its only trace.

**Stats zeroed on every restart.** The endpoint reads an in-memory cache that
starts empty. `account_stats` held the real numbers the whole time and nothing
ever loaded them, so an account only recovered when it happened to receive its
next call.

**The shutdown deadline on recording work was fake.** `processRecording` used
`time.Sleep`, which nothing can interrupt, so the context I gave it only bounded
the database call at the end. A shutdown that had already run out of budget still
waited for the full sleep regardless. Found this one testing my own fix, not from
the ops report — confirmed with `git stash` against the original code, which
panics reaching a nil store because it never looks at the cancelled context
before doing the work.

**The account aggregate counted events instead of calls.** `calls.call_id` is a
primary key and the call upsert replaces the row on conflict, so `calls` holds
one row for a call however many events describe it — a correction, a later
status update. `account_stats` was incremented per event regardless. One call
reported twice under different `event_id`s came out as two calls with both
durations summed: 220 seconds and a count of 2 for a call that lasted 120. This
is the more literal reading of "counts drifting higher than the actual number of
calls" in the ops report — a separate cause from the redelivery race, and one the
first fix did not touch.

## Deduplication

`events.event_id` now carries a unique index, and ingestion runs
`INSERT ... ON CONFLICT (event_id) DO NOTHING RETURNING id` in one transaction
with the call upsert and the stats increment. No row back means it is a
redelivery, and we stop there. Distinguishing a call's first report from a
restatement uses the same transaction: `SELECT ... FOR UPDATE` on the call row
before the upsert, so the account's `call_count` only moves on a genuinely new
call and a restatement only adjusts the duration by the delta.

The property I wanted is that the record of having seen a delivery commits in the
same transaction as the work that delivery caused. It cannot outlive that work,
and the work cannot happen twice.

Redis `SETNX` was the obvious alternative and it is faster, but it cannot give
that. Redis cannot take part in a Postgres transaction, so you end up with two
sources of truth that can disagree. Eviction under memory pressure, or a restart
without persistence, loses the key and you double-count. A crash between the
`SETNX` and the Postgres commit leaves the key set with nothing written, and the
retry is dropped permanently. Wrong in both directions, and neither case is
detectable afterwards.

Catching the `23505` unique violation would give the same guarantee, but a raised
constraint violation aborts the surrounding transaction in Postgres, so
continuing would need a savepoint. `ON CONFLICT DO NOTHING` avoids the error path
altogether. `SELECT ... FOR UPDATE` also works, but it serialises and costs an
extra round trip for something the index already does in a single statement.

The cost I am accepting: `events` grows without bound and I have not touched
retention.

## At 10,000 webhooks/second

This design does not hold at that rate. `DB_MAX_CONNS` is 20 and every delivery
is a transaction with three or four statements, so that is 30,000+
statements/second through 20 connections before anything else goes wrong.

I would make the endpoint a thin durable append — Kafka or Redis Streams —
return 202, and process from consumer workers. Deduplication becomes two-tier:
Redis `SETNX` as a cheap pre-filter that sheds most redeliveries without touching
Postgres, with the unique index still the authority for whatever gets through.
Redis as an optimisation, never as the source of truth, for the same reason I did
not use it alone.

`account_stats` is the next bottleneck: one row per account under constant
`UPDATE` contention, worsened by the `SELECT ... FOR UPDATE` the restatement fix
now takes on every call. Either batch increments into short windows and flush
them, or shard the counter across several rows per account and sum on read.
`events` would need partitioning by `received_at` with a retention policy.

Recording work would move into a bounded worker pool with backoff and a
dead-letter queue instead of one goroutine per delivery, which also removes the
unbounded-goroutine problem the current code has under load. Across replicas the
in-memory cache stops being coherent at all, so it becomes shared state or a
short-TTL read-through.

## Not fixed

Robustness gaps found while testing, judged lower priority than the eight
defects above and left for the write-up rather than the time box:

- `getAccountStats` reads only the in-memory cache, with no fallback to
  Postgres. Fine on one replica; incoherent the moment there is more than one.
- `AllAccountStats` loads every account into memory at startup — unbounded in
  principle, though fine at the scale this runs at.
- Postgres reports itself healthy over the Unix socket while its init scripts
  still have TCP listening disabled, so compose can release the app into a
  connection that gets refused. I bounded how long `store.New` will wait on that
  connection, but there is still no retry — a transient failure still exits the
  process rather than backing off and trying again. This bit me twice locally.
- `occurred_at` is decoded from the payload but never stored as its own column,
  only inside the JSON blob.
- `failed` and `no_answer` increment `call_count` exactly like `completed`. That
  reads like a product decision rather than a bug, so I left it alone rather
  than guessing.

## Security

Out of scope per the brief — authentication, signature verification and rate
limiting are explicitly not what this exercise is testing — but worth naming
rather than leaving silent, since several are the kind of thing that would come
up in production before the throughput ever did:

- No signature verification or authentication on the webhook, and no
  authorization on the stats read. Anyone who can reach the endpoint can inflate
  an account's numbers or read another account's totals. This is what I would do
  first, ahead of everything else on this list.
- No HTTP server timeouts (`ReadHeaderTimeout`, `ReadTimeout`, `WriteTimeout`,
  `IdleTimeout`) and no request body size limit. A slow, unauthenticated client
  can hold connections open indefinitely or send an oversized body.
- One cheap POST with a `recording_url` costs the caller nothing but holds a
  goroutine for up to 30 seconds and takes a pooled connection at the end of it,
  against a pool of 20. A modest burst of these can starve ingestion for
  everyone.
- Compose publishes Postgres and Redis on `0.0.0.0`, and Redis has no password.
  Fine for local development; not something to carry into a shared environment
  unchanged.
- The container runs as root, the database connection uses `sslmode=disable`,
  and credentials are hardcoded in `docker-compose.yml`.
- `recording_url` is stored in plaintext in both `calls` and inside the `events`
  payload, with no expiry. If these are ever capability URLs rather than public
  links, that is a long-lived secret duplicated across two tables.
- `govulncheck` found six reachable CVEs. I bumped `golang.org/x/text` to
  v0.39.0, which was the one dependency actually behind. The other five are in
  the standard library itself (`crypto/tls`, `net/http`, `encoding/xml`,
  `encoding/asn1`) and need a `go1.26.6` toolchain — the Dockerfile currently
  builds on `golang:1.25`, so the deployed binary is older than what I tested
  with locally.

## Tests

Seven tests fail against the code they are checking and pass after the fix:
concurrent redeliveries, the cache race (under `-race`), unmarked recordings,
the poisoned retry, the fake shutdown deadline, restated calls being
double-counted, and an oversized duration returning 500 instead of 400. Two are
regression tests rather than fails-first, because the fix introduces the API the
test calls — draining background work on shutdown, and restoring stats at
startup. `TestRestoreStatsSurvivesRestart` at least asserts the broken state
explicitly before restoring.

Run the suite with `-race`. The cache defect is invisible without it.
