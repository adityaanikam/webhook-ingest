# webhook-ingest

Go service that receives call-completion webhooks from a telephony provider,
stores them, and keeps per-account call stats.

This started as a take-home assignment shipped in a known-broken state. This
README describes the fixed service as submitted; the reasoning behind each fix
and the tradeoffs are in [SOLUTION.md](SOLUTION.md).

## What was wrong

Concurrent webhook redeliveries could double-count a call. An unlocked
in-memory cache lost updates under load. Recordings never got marked processed
because the background job ran on a context that was already cancelled by the
time it started. A deploy could drop whatever recording work was still
in-flight. A partial write could mark a delivery as seen without ever applying
its stats, which meant the provider's retry got silently discarded. Stats came
back as zero after every restart. And once redelivery dedup was fixed, a
second counting bug turned up: a call restated under a new event_id was
counted twice instead of once.

All of that's fixed now, with a test for each one — see the commit history,
most fixes have a failing test in the commit before them. `SOLUTION.md` has
the full writeup, including why I picked a Postgres unique index over Redis
for deduplication, and what's still not fixed (documented, not built, since
auth/signing/rate-limiting are out of scope for this exercise).

## Running it

```bash
docker compose up -d --build   # postgres, redis, the service
curl localhost:8080/healthz    # -> ok
go test ./...
```

To wipe and start clean: `docker compose down -v && docker compose up -d --build`.

The postgres healthcheck can report healthy before postgres is actually
accepting TCP connections — it checks over the unix socket while the init
scripts are still running. If the app container exits on first boot, that's
why; `docker compose up -d app` again once postgres is up.

Already running postgres or redis locally? Copy `.env.example` to `.env`,
change `APP_PORT` / `POSTGRES_PORT` / `REDIS_PORT`, and point `DATABASE_URL` /
`REDIS_ADDR` at your ports.

Migrations are plain SQL in `migrations/`, applied in order on first start of
an empty volume.

To catch the cache race, run the suite with `-race` (needs a container since
cgo's race detector doesn't build cleanly on Windows without a gcc toolchain):

```bash
docker run --rm -v "${PWD}:/src" -w /src --network webhook-ingest_default \
  -e DATABASE_URL="postgres://webhook:webhook@postgres:5432/webhook?sslmode=disable" \
  -e REDIS_ADDR="redis:6379" \
  golang:1.25 go test -race ./...
```

## API

**`POST /webhooks/calls`**

```json
{
  "event_id":      "evt_01H8XK2M9P",
  "call_id":       "call_9f2ab31c",
  "account_id":    "acc_123",
  "status":        "completed",
  "duration_sec":  143,
  "recording_url": "https://recordings.example.com/9f2ab31c.wav",
  "occurred_at":   "2026-08-13T09:12:00Z"
}
```

`status` is `completed`, `failed`, or `no_answer`. Redelivering the same
`event_id` is safe and won't double-count. `duration_sec` above int32 (or
negative) gets rejected as a 400.

**`GET /accounts/{account_id}/stats`** — in-memory aggregate, seeded from the
`account_stats` table at startup so it doesn't read as zero after a restart.

**`GET /healthz`**

## Layout

```
cmd/server/           entrypoint
internal/config/      env config
internal/store/       Postgres repository — RecordDelivery does the event
                       insert, call upsert, and stats update as one transaction
internal/stats/       in-memory per-account totals
internal/ingest/      webhook ingestion and recording processing
internal/httpapi/     routes and handlers
internal/redisclient/ Redis connection — kept connected but not used for
                       dedup; see SOLUTION.md for why
internal/testutil/    shared test setup
migrations/           schema, applied in order
```
