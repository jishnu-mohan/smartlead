import { randomUUID } from 'node:crypto';
import { config } from './config.js';
import { query } from './db.js';

export interface OutgoingMessage {
  emailId: number;
  mailboxId: number;
  to: string;
  subject: string;
  body: string;
}

export type SendOutcome =
  | { kind: 'sent'; providerMessageId: string; deduped: boolean }
  | { kind: 'transient'; error: string }
  | { kind: 'throttled'; error: string }
  | { kind: 'bounce'; error: string }
  | { kind: 'ambiguous'; error: string };

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

function latency(): number {
  const { minLatencyMs, maxLatencyMs } = config.provider;
  return minLatencyMs + Math.random() * (maxLatencyMs - minLatencyMs);
}

function newMessageId(): string {
  return `pm_${randomUUID()}`;
}

// One row per physical transmission (both mailbox types) — the source of truth for verify.
async function logRealSend(key: string, mailboxId: number, messageId: string): Promise<void> {
  await query(
    'INSERT INTO provider_sends (idempotency_key, mailbox_id, provider_message_id) VALUES ($1, $2, $3)',
    [key, mailboxId, messageId],
  );
}

export async function send(
  msg: OutgoingMessage,
  idempotencyKey: string,
  supportsIdempotency: boolean,
): Promise<SendOutcome> {
  if (supportsIdempotency) {
    const existing = await query<{ provider_message_id: string }>(
      'SELECT provider_message_id FROM provider_accepted WHERE idempotency_key = $1',
      [idempotencyKey],
    );
    if (existing.rowCount && existing.rows[0]) {
      await sleep(latency());
      return { kind: 'sent', providerMessageId: existing.rows[0].provider_message_id, deduped: true };
    }
  }

  await sleep(latency());
  const { rateSuccess, rateTransient, rateThrottled, rateBounce } = config.provider;
  const r = Math.random();
  const tSuccess = rateSuccess;
  const tTransient = tSuccess + rateTransient;
  const tThrottled = tTransient + rateThrottled;
  const tBounce = tThrottled + rateBounce;

  if (r < tSuccess) {
    return accept(idempotencyKey, msg.mailboxId, supportsIdempotency);
  }
  if (r < tTransient) {
    return { kind: 'transient', error: 'temporary provider failure (timeout/5xx)' };
  }
  if (r < tThrottled) {
    return { kind: 'throttled', error: 'provider asked us to slow down for this mailbox' };
  }
  if (r < tBounce) {
    return { kind: 'bounce', error: 'hard bounce: recipient rejected (permanent)' };
  }

  // Ambiguous: physically sent, but the call times out before the ack.
  const id = newMessageId();
  if (supportsIdempotency) {
    await query(
      `INSERT INTO provider_accepted (idempotency_key, provider_message_id)
       VALUES ($1, $2) ON CONFLICT (idempotency_key) DO NOTHING`,
      [idempotencyKey, id],
    );
  }
  await logRealSend(idempotencyKey, msg.mailboxId, id);
  await sleep(config.provider.ambiguousTimeoutMs);
  return { kind: 'ambiguous', error: 'timeout before ack (message was physically sent)' };
}

async function accept(
  idempotencyKey: string,
  mailboxId: number,
  supportsIdempotency: boolean,
): Promise<SendOutcome> {
  const id = newMessageId();

  if (!supportsIdempotency) {
    await logRealSend(idempotencyKey, mailboxId, id);
    return { kind: 'sent', providerMessageId: id, deduped: false };
  }

  const ins = await query<{ provider_message_id: string }>(
    `INSERT INTO provider_accepted (idempotency_key, provider_message_id)
     VALUES ($1, $2) ON CONFLICT (idempotency_key) DO NOTHING
     RETURNING provider_message_id`,
    [idempotencyKey, id],
  );
  if (ins.rowCount && ins.rows[0]) {
    await logRealSend(idempotencyKey, mailboxId, id);
    return { kind: 'sent', providerMessageId: ins.rows[0].provider_message_id, deduped: false };
  }
  const existing = await query<{ provider_message_id: string }>(
    'SELECT provider_message_id FROM provider_accepted WHERE idempotency_key = $1',
    [idempotencyKey],
  );
  return { kind: 'sent', providerMessageId: existing.rows[0]!.provider_message_id, deduped: true };
}
