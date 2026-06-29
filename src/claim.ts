import { config } from './config.js';
import { query } from './db.js';

export interface ClaimedEmail {
  id: number;
  campaign_id: string;
  mailbox_id: number;
  to_address: string;
  subject: string;
  body: string;
  attempts: number;
  max_attempts: number;
  idempotency_key: string;
  supports_idempotency: boolean;
}

export async function claimBatch(): Promise<ClaimedEmail[]> {
  const { rows } = await query<ClaimedEmail>(
    `UPDATE scheduled_emails se SET
        status = 'sending',
        locked_by = $1,
        lease_expires_at = now() + make_interval(secs => $2),
        attempts = attempts + 1,
        dispatch_started_at = NULL,
        updated_at = now()
     WHERE se.id IN (
       SELECT id FROM scheduled_emails se
       WHERE status IN ('pending', 'unknown')
         AND next_attempt_at <= now()
         -- skip mailboxes with no rate slot free yet (keeps a saturated backlog dormant).
         -- Burst-aware: eligible while the cursor is within burst*T ahead of now (matches claimSlot).
         AND EXISTS (
               SELECT 1 FROM mailboxes m WHERE m.id = se.mailbox_id
                 AND COALESCE(m.next_slot_at, now())
                     <= now() + (interval '1 hour' / GREATEST(m.hourly_limit - m.burst, 1)) * m.burst
             )
       ORDER BY next_attempt_at
       FOR UPDATE SKIP LOCKED
       LIMIT $3
     )
     RETURNING se.id, se.campaign_id, se.mailbox_id, se.to_address, se.subject,
               se.body, se.attempts, se.max_attempts, se.idempotency_key,
               (SELECT supports_idempotency FROM mailboxes WHERE id = se.mailbox_id)
                 AS supports_idempotency`,
    [config.workerId, config.leaseTtlMs / 1000, config.batchSize],
  );
  return rows;
}
