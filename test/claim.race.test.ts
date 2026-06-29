import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import pg from 'pg';
import { claimBatch } from '../src/claim.js';
import { pool, closePool } from '../src/db.js';

// Proves FOR UPDATE SKIP LOCKED hands each row to exactly one claimer under concurrency.
let dbUp = false;

async function dbReachable(): Promise<boolean> {
  try {
    const probe = new pg.Pool({ connectionString: process.env.DATABASE_URL ?? undefined, max: 1 });
    await probe.query('SELECT 1');
    await probe.end();
    return true;
  } catch {
    return false;
  }
}

beforeAll(async () => {
  dbUp = await dbReachable();
  if (!dbUp) return;
  // Minimal schema + a small backlog, isolated from the seed.
  await pool.query(`CREATE TABLE IF NOT EXISTS mailboxes (
     id BIGINT PRIMARY KEY, email_address TEXT NOT NULL, hourly_limit INT NOT NULL DEFAULT 50,
     burst INT NOT NULL DEFAULT 0, supports_idempotency BOOLEAN NOT NULL DEFAULT true,
     next_slot_at TIMESTAMPTZ)`);
  await pool.query(`DO $$ BEGIN
     CREATE TYPE email_status AS ENUM ('pending','sending','sent','failed','dead','unknown');
   EXCEPTION WHEN duplicate_object THEN NULL; END $$`);
  await pool.query(`CREATE TABLE IF NOT EXISTS scheduled_emails (
     id BIGSERIAL PRIMARY KEY, campaign_id BIGINT NOT NULL, mailbox_id BIGINT NOT NULL,
     to_address TEXT NOT NULL, subject TEXT NOT NULL, body TEXT NOT NULL,
     scheduled_at TIMESTAMPTZ NOT NULL DEFAULT now(), status email_status NOT NULL DEFAULT 'pending',
     attempts INT NOT NULL DEFAULT 0, max_attempts INT NOT NULL DEFAULT 8,
     next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(), locked_by TEXT, lease_expires_at TIMESTAMPTZ,
     dispatch_started_at TIMESTAMPTZ, idempotency_key TEXT NOT NULL, provider_message_id TEXT,
     last_error TEXT, created_at TIMESTAMPTZ NOT NULL DEFAULT now(), updated_at TIMESTAMPTZ NOT NULL DEFAULT now())`);
  await pool.query('TRUNCATE scheduled_emails RESTART IDENTITY');
  await pool.query(`INSERT INTO mailboxes (id, email_address) VALUES (1, 'mb1@example.com')
     ON CONFLICT (id) DO NOTHING`);
  const values = Array.from({ length: 500 }, (_, i) =>
    `(1, 1, 'r${i}@example.com', 's', 'b', 'race-${i}')`,
  ).join(',');
  await pool.query(
    `INSERT INTO scheduled_emails (campaign_id, mailbox_id, to_address, subject, body, idempotency_key)
     VALUES ${values}`,
  );
});

afterAll(async () => {
  if (dbUp) await closePool();
});

describe('claimBatch under concurrency', () => {
  it('hands each row to exactly one worker (no double-claim)', async (ctx) => {
    if (!dbUp) return ctx.skip();

    const results = await Promise.all(Array.from({ length: 10 }, () => claimBatch()));
    const ids = results.flat().map((r) => r.id);

    expect(new Set(ids).size).toBe(ids.length); // no id claimed twice
    expect(ids.length).toBe(500); // every row claimed exactly once
  });
});
