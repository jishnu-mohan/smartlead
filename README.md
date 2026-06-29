# Send Worker

A fleet-safe email send worker. Many copies run against one PostgreSQL, drain a backlog of
scheduled emails, and dispatch them through a (deliberately flaky) provider — **without ever
double-sending and without pushing any mailbox past its hourly limit**, even when workers are
`kill -9`'d mid-run.

Design and trade-offs are in **[DESIGN.md](./DESIGN.md)**.

- **Language/stack:** Node.js + TypeScript, PostgreSQL (via pgbouncer), simulated provider.
- **Coordination:** PostgreSQL only — no external broker. Workers are stateless.

## Quick start

```bash
docker compose up --build --scale worker=5
```

Brings up Postgres + pgbouncer, runs migrations, seeds ~10k pending emails across 10
campaigns / 50 mailboxes, then starts 5 workers that drain the backlog. Workers connect
through pgbouncer so the fleet's connections multiplex onto a small fixed pool.

Assert the guarantees (after it has drained, or any time):

```bash
docker compose run --rm verify
```

→ `ALL CHECKS PASSED`: no orphaned rows, no duplicate sends, every sent email sent exactly
once, no mailbox over its cap.

## Reproduce the guarantees

**No duplicates under concurrency + crashes** — kill workers mid-run, then verify:

```bash
docker compose up --build --scale worker=5      # let it run
docker compose kill --signal=KILL <worker-id>   # crash one or two (repeat)
docker compose run --rm verify                  # totals still correct
```

The reaper recovers work the dead workers held; the idempotent provider ensures the in-flight
ones aren't sent twice.

**Per-mailbox rate limit** — `verify` checks no mailbox exceeded its own `hourly_limit`. To
see the pacing directly, query the physical-send log:

```sql
-- gaps between a mailbox's sends ≈ 3600 / hourly_limit seconds
SELECT mailbox_id, round(extract(epoch FROM sent_at - lag(sent_at)
  OVER (PARTITION BY mailbox_id ORDER BY sent_at))::numeric, 2) AS gap_secs
FROM provider_sends ORDER BY mailbox_id, sent_at LIMIT 20;
```

## Tests

```bash
npm test          # vitest — includes the no-double-claim concurrency test
npm run typecheck # tsc --noEmit
```

`test/claim.race.test.ts` fires 10 concurrent claimers at a seeded table and asserts every
row is claimed by exactly one. It skips if no Postgres is reachable.

## Configuration

Everything is env-driven with sane defaults

| Var | Default | Meaning |
|---|---|---|
| `BATCH_SIZE` | 100 | rows claimed per poll |
| `SEND_CONCURRENCY` | 20 | in-flight sends per worker |
| `LEASE_TTL_MS` | 30000 | claim lease before the reaper reclaims |
| `MAX_ATTEMPTS` | 3 | retries before dead-letter |
| `PROVIDER_RATE_*` | 0.80/0.12/0.05/0.03/0.01 | success / transient / throttled / bounce / ambiguous |
| `NUM_EMAILS`, `NUM_MAILBOXES`, `HOURLY_LIMIT`, `IDEMPOTENCY_RATIO` | 10000 / 50 / 50 / 0.3 | seed sizing (not hard-coded) |
| `BURST` | 0 | per-mailbox back-to-back sends, reserved from `HOURLY_LIMIT` (0 = strict pacing) |

## Layout

```
src/
  config.ts        env-driven config
  db.ts            pg pool + helpers
  claim.ts         FOR UPDATE SKIP LOCKED batch claim
  rateLimiter.ts   per-mailbox GCRA cursor
  provider.ts      simulated, per-mailbox-idempotent provider
  worker.ts        claim → reserve slot → send → settle
  reaper.ts        expired-lease crash recovery
  metrics.ts       counters + optional /metrics endpoint
  logger.ts        pino structured logs
  index.ts         entrypoint + graceful shutdown
  migrations/      schema
  scripts/         migrate · seed · verify
test/              concurrency claim test
docker-compose.yml db + pgbouncer + migrate + seed + N workers
```
