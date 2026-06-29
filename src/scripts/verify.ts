import { pool, closePool } from '../db.js';

// Asserts the guarantees against the current DB state (run after draining). Exits non-zero on
// any violation. Per-mailbox guarantee: idempotent -> exactly-once, others -> at-most-once;
// universal invariant: no email is ever physically sent more than once.

interface Check {
  name: string;
  pass: boolean;
  detail: string;
}

async function scalar(sql: string): Promise<number> {
  const { rows } = await pool.query<{ n: string }>(sql);
  return Number(rows[0]?.n ?? 0);
}

async function main(): Promise<void> {
  const checks: Check[] = [];

  const statusRows = (
    await pool.query<{ status: string; n: string }>(
      'SELECT status, count(*) n FROM scheduled_emails GROUP BY status ORDER BY status',
    )
  ).rows;
  const byStatus = Object.fromEntries(statusRows.map((r) => [r.status, Number(r.n)]));
  const total = Object.values(byStatus).reduce((a, b) => a + b, 0);
  const inFlight = (byStatus['pending'] ?? 0) + (byStatus['sending'] ?? 0) + (byStatus['unknown'] ?? 0);
  const drained = inFlight === 0;

  checks.push({
    name: 'no orphaned "sending" rows',
    pass: (byStatus['sending'] ?? 0) === 0,
    detail: `sending=${byStatus['sending'] ?? 0}`,
  });

  const physicalDupes = await scalar(
    `SELECT count(*) n FROM (
       SELECT idempotency_key FROM provider_sends GROUP BY idempotency_key HAVING count(*) > 1
     ) d`,
  );
  checks.push({
    name: 'no email physically sent more than once (all mailboxes)',
    pass: physicalDupes === 0,
    detail: `keys sent >1x = ${physicalDupes}`,
  });

  const dupIds = await scalar(
    `SELECT count(*) n FROM (
       SELECT provider_message_id FROM scheduled_emails
       WHERE status = 'sent' AND provider_message_id IS NOT NULL
       GROUP BY provider_message_id HAVING count(*) > 1
     ) d`,
  );
  checks.push({
    name: 'no provider_message_id shared by two emails',
    pass: dupIds === 0,
    detail: `duplicate ids = ${dupIds}`,
  });

  const sentNotExactlyOnce = await scalar(
    `SELECT count(*) n FROM scheduled_emails se
     WHERE se.status = 'sent'
       AND (SELECT count(*) FROM provider_sends ps WHERE ps.idempotency_key = se.idempotency_key) <> 1`,
  );
  checks.push({
    name: 'every "sent" email was physically sent exactly once',
    pass: sentNotExactlyOnce === 0,
    detail: `sent-but-not-exactly-1-physical-send = ${sentNotExactlyOnce}`,
  });

  const idemSentMissingAccept = await scalar(
    `SELECT count(*) n FROM scheduled_emails se
     JOIN mailboxes m ON m.id = se.mailbox_id
     WHERE se.status = 'sent' AND m.supports_idempotency
       AND NOT EXISTS (SELECT 1 FROM provider_accepted pa WHERE pa.idempotency_key = se.idempotency_key)`,
  );
  checks.push({
    name: 'idempotent mailboxes: every sent email accepted by provider',
    pass: idemSentMissingAccept === 0,
    detail: `missing-accept = ${idemSentMissingAccept}`,
  });

  const atMostOnceUnknown = await scalar(
    `SELECT count(*) n FROM scheduled_emails se
     JOIN mailboxes m ON m.id = se.mailbox_id
     WHERE se.status = 'unknown' AND NOT m.supports_idempotency`,
  );
  checks.push({
    name: 'at-most-once mailboxes never sit in retryable "unknown"',
    pass: atMostOnceUnknown === 0,
    detail: `at-most-once unknown = ${atMostOnceUnknown}`,
  });

  const overCap = (
    await pool.query<{ mailbox_id: string; n: string; hourly_limit: number }>(
      `SELECT ps.mailbox_id, count(*) n, m.hourly_limit
       FROM provider_sends ps JOIN mailboxes m ON m.id = ps.mailbox_id
       WHERE ps.sent_at > now() - interval '1 hour'
       GROUP BY ps.mailbox_id, m.hourly_limit
       HAVING count(*) > m.hourly_limit`,
    )
  ).rows;
  checks.push({
    name: 'no mailbox over its own hourly_limit',
    pass: overCap.length === 0,
    detail: overCap.length === 0 ? 'all within cap' : `violations=${JSON.stringify(overCap)}`,
  });

  // Observability (not pass/fail): of the abandoned emails, how many actually went out.
  const mbTypes = (
    await pool.query<{ supports_idempotency: boolean; n: string }>(
      'SELECT supports_idempotency, count(*) n FROM mailboxes GROUP BY 1 ORDER BY 1 DESC',
    )
  ).rows;
  const abandoned = byStatus['abandoned'] ?? 0;
  const abandonedActuallySent = await scalar(
    `SELECT count(*) n FROM scheduled_emails se
     WHERE se.status = 'abandoned'
       AND EXISTS (SELECT 1 FROM provider_sends ps WHERE ps.idempotency_key = se.idempotency_key)`,
  );

  console.log('\n=== send-worker verification ===');
  console.log('status counts:', byStatus, `(total ${total})`);
  console.log(
    'mailbox types:',
    mbTypes.map((r) => `${r.supports_idempotency ? 'exactly-once' : 'at-most-once'}=${r.n}`).join(', '),
  );
  console.log(drained ? 'state: DRAINED' : 'state: NOT yet drained (pending/sending/unknown remain)');
  if (abandoned > 0) {
    console.log(
      `at-most-once outcomes: ${abandoned} abandoned — ${abandonedActuallySent} likely delivered, ` +
        `${abandoned - abandonedActuallySent} true drops (the price of never double-sending)`,
    );
  }
  console.log('');

  let ok = true;
  for (const c of checks) {
    if (!c.pass) ok = false;
    console.log(`[${c.pass ? 'PASS' : 'FAIL'}] ${c.name} — ${c.detail}`);
  }
  console.log('');
  console.log(ok ? 'ALL CHECKS PASSED' : 'CHECKS FAILED');
  if (!drained) console.log('(run again after the backlog drains for the full guarantee set)');
  if (!ok) process.exitCode = 1;
}

main()
  .then(closePool)
  .catch(async (err) => {
    console.error('verify failed', err);
    await closePool();
    process.exit(1);
  });
