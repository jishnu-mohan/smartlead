# DESIGN

A worker that turns scheduled emails into real sends. N copies share one PostgreSQL,
processes get `kill -9`'d, and the provider sometimes accepts a message but times out before
acking. Two non-negotiables: **never send twice**, and **never exceed a mailbox's hourly
limit**. PostgreSQL is the only coordinator — no external broker; workers are stateless.

Each worker loops: **claim a batch → for each email: reserve a rate slot → mark dispatch →
send → settle**. A background **reaper** recovers work from crashed workers.

## 1. How does claiming stay race-free under N workers, and what is the DB doing?

The classic bug is `SELECT … WHERE status='pending'` then a separate `UPDATE` — two workers
read the same rows in the gap and both send. Claiming is instead a **single atomic statement**
([src/claim.ts](src/claim.ts)):

```sql
UPDATE scheduled_emails SET status='sending', locked_by=$me, lease_expires_at=now()+ttl,
       attempts=attempts+1, dispatch_started_at=NULL
WHERE id IN (
  SELECT id FROM scheduled_emails
  WHERE status IN ('pending','unknown') AND next_attempt_at <= now()
    AND <mailbox has a rate slot free>          -- the rate-limit gate
  ORDER BY next_attempt_at FOR UPDATE SKIP LOCKED LIMIT $batch
) RETURNING …;
```

`FOR UPDATE` row-locks the selected rows; `SKIP LOCKED` makes a concurrent worker **step
over** rows another worker already holds instead of blocking. So two workers never select the
same row and never wait on each other — they get disjoint batches. One statement = no
read-then-write gap. The DB provides the mutual exclusion. A partial index on
`(next_attempt_at) WHERE status IN ('pending','unknown')` keeps the claim fast as the table
fills with terminal rows.

## 2. Delivery guarantee, and the ambiguous timeout

The guarantee is **per mailbox**, with one universal invariant: **no email is ever physically
sent more than once** (provable from `provider_sends`, a log of every real transmission).

- **Idempotent provider → exactly-once.** Durable intent (`dispatch_started_at` set *before*
  the send) + a stable `idempotency_key` + provider-side dedup. The provider's `provider_accepted`
  table has the key as `PRIMARY KEY`: a real send happens only when an insert wins, so a key is
  accepted at most once, fleet-wide. On the **ambiguous timeout** the email is marked `unknown`
  (visible), re-claimed, and the same-key retry dedupes to the same id → `sent` exactly once.
- **Non-idempotent provider → at-most-once.** Exactly-once is impossible there (Two Generals),
  so on ambiguous the email is `abandoned` — never retried, never duplicated.

The `dispatch_started_at` marker is what lets recovery distinguish "never sent" (safe to
retry) from "maybe sent" (ambiguous). Honest boundary: true exactly-once *requires*
provider-side idempotency; we use it where available and degrade to at-most-once otherwise.

## 3. Per-mailbox limits without serialising the fleet

A per-mailbox **GCRA cursor** — one timestamp, `next_slot_at`, advanced by an atomic UPDATE
([src/rateLimiter.ts](src/rateLimiter.ts)):

```sql
UPDATE mailboxes
   SET next_slot_at = GREATEST(COALESCE(next_slot_at,now()), now()) + (interval '1 hour' / hourly_limit)
 WHERE id = $1 AND COALESCE(next_slot_at,now()) <= now()
RETURNING id;
```

A grant only happens when the cursor has passed `now`, and advances it by `T = 1h/limit`. So
consecutive sends are **≥ T apart ⇒ ≤ `hourly_limit` in any rolling hour**, strictly. It
doesn't serialise the fleet because the only lock is that one mailbox row, held for one O(1)
update — no global lock, no advisory lock, no ledger, no count scan; different mailboxes are
fully parallel. The **claim is gated on the cursor**, so a saturated mailbox's backlog is
never claimed (no thundering herd) and workers flow to other mailboxes. It paces rather than
bursts, which is desirable for deliverability.

An optional per-mailbox `burst` (config `BURST`, default 0) is **reserved from the limit**:
refill becomes `(hourly_limit - burst)/hour` and the cursor may run up to `burst·T` ahead, so
up to `burst` sends can go back-to-back while any rolling hour still stays `≤ hourly_limit`.
It's the same single atomic UPDATE, so concurrent grants can't over-spend the burst.

## 4. Retry, backoff, and dead-letter

| Outcome | Action |
|---|---|
| transient | retry: `pending` with capped exponential backoff + full jitter |
| throttled | back off the whole mailbox |
| bounce | `dead` immediately, never retried |
| ambiguous | `unknown` (idempotent retry) / `abandoned` (at-most-once) |
| attempts ≥ max_attempts | `dead` — the no-infinite-loop guarantee |

`attempts` is bumped at claim time, so an email that crashes mid-send still counts toward its
budget. Full jitter prevents the fleet from retrying in lockstep.

## 5. What I cut, and what changes for 10M+/day across many machines

**Cut (time-box):** campaign fairness, a global throughput ceiling, a circuit breaker, a real
broker, a reconciliation worker, and delivery/bounce tracking.

**At scale:** 10M/day ≈ 116 sends/sec average — well within one Postgres.
The first throughput wall is connections (solved with
**pgbouncer**); past that, batch the settle writes, tune fillfactor and move the rate cursor to **Redis**, then **shard by mailbox** / partition for retention. A broker would replace polling for
distribution, but it's at-least-once, so Postgres stays the system-of-record.

## Key assumptions

- "Hourly limit" is enforced as a **paced rate** (with support for burst via config), which for cold email is preferable
  to bursting; this is stricter than the literal "≤ N per rolling hour."
- Single PostgreSQL is the source of truth, with an authoritative clock (`now()`); all timing
  uses DB time, never worker clocks.
- Slots/attempts are counted at attempt time (conservative: protect reputation over throughput).

## How the guarantees are verified

- `test/claim.race.test.ts` — 10 concurrent claimers, asserts each row claimed exactly once.
- `src/scripts/verify.ts` — run after a chaos run (`docker compose kill --signal=KILL …`):
  asserts no orphaned `sending` rows, no key physically sent twice, every `sent` email sent
  exactly once, no `provider_message_id` shared, and no mailbox over its cap.
