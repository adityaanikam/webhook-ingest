# Solution

## What was broken

Six defects. Four of them are in the ops report; two were sitting behind those.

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

Two more that ops hadn't spotted:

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

## Deduplication

`events.event_id` now carries a unique index, and ingestion runs
`INSERT ... ON CONFLICT (event_id) DO NOTHING RETURNING id` in one transaction
with the call upsert and the stats increment. No row back means it is a
redelivery, and we stop there.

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
is a transaction with three writes, so that is 30,000 writes/second through 20
connections before anything else goes wrong.

I would make the endpoint a thin durable append — Kafka or Redis Streams —
return 202, and process from consumer workers. Deduplication becomes two-tier:
Redis `SETNX` as a cheap pre-filter that sheds most redeliveries without touching
Postgres, with the unique index still the authority for whatever gets through.
Redis as an optimisation, never as the source of truth, for the same reason I did
not use it alone.

`account_stats` is the next bottleneck: one row per account under constant
`UPDATE` contention. Either batch increments into short windows and flush them,
or shard the counter across several rows per account and sum on read. `events`
would need partitioning by `received_at` with a retention policy.

Recording work would move into a bounded worker pool with backoff and a
dead-letter queue instead of one goroutine per delivery, which also removes the
unbounded-goroutine problem the current code has under load. Across replicas the
in-memory cache stops being coherent at all, so it becomes shared state or a
short-TTL read-through.

## Not fixed

Out of scope per the brief, but worth naming:

- No signature verification. Anyone who can reach the endpoint can inflate an
  account's numbers. This is what I would do next.
- The service exits on a failed database connection at startup with no retry, and
  compose sets no restart policy, so a transient blip kills the container
  permanently. Related: the postgres healthcheck runs `pg_isready` over the Unix
  socket while the init scripts still have TCP listening disabled, so compose
  reports the container healthy and releases the app into a refused connection.
  This bit me twice during setup.
- `Validate` accepts a `duration_sec` past int32, which `calls.duration_sec`
  cannot store. That is a 500 today and should be a 400.
- `occurred_at` is never stored as a column, only inside the payload JSON.
- `failed` and `no_answer` increment `call_count` exactly like `completed`, even
  though `IncrementAccountStats` is documented as folding in "one completed
  call". That reads like a product decision rather than a bug, so I left it
  alone.

## Tests

Four tests fail against the original code and pass after the fix: concurrent
redeliveries, the cache race (under `-race`), unmarked recordings, and the
poisoned retry. Two are regression tests rather than fails-first, because the fix
introduces the API the test calls — draining background work on shutdown, and
restoring stats at startup. `TestRestoreStatsSurvivesRestart` at least asserts
the broken state explicitly before restoring.

Run the suite with `-race`. The cache defect is invisible without it.
