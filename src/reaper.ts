import { query } from './db.js';
import { logger } from './logger.js';
import { inc } from './metrics.js';

export async function runReaperOnce(): Promise<void> {
  // Crashed before dispatch -> never sent -> safe to requeue.
  const requeued = await query(
    `UPDATE scheduled_emails SET
        status = 'pending', locked_by = NULL, lease_expires_at = NULL, updated_at = now()
     WHERE status = 'sending' AND lease_expires_at < now() AND dispatch_started_at IS NULL`,
  );
  if (requeued.rowCount) inc('reaped_requeued', requeued.rowCount);

  // Crashed after dispatch on an idempotent mailbox -> maybe sent -> idempotent retry.
  const toUnknown = await query(
    `UPDATE scheduled_emails se SET
        status = 'unknown', locked_by = NULL, lease_expires_at = NULL,
        next_attempt_at = now(),
        last_error = 'reaped: died after dispatch (maybe sent)', updated_at = now()
     WHERE se.status = 'sending' AND se.lease_expires_at < now() AND se.dispatch_started_at IS NOT NULL
       AND (SELECT supports_idempotency FROM mailboxes m WHERE m.id = se.mailbox_id)`,
  );
  if (toUnknown.rowCount) inc('reaped_unknown', toUnknown.rowCount);

  // Same, but at-most-once mailbox -> can't dedupe a retry -> abandon (never duplicate).
  const toAbandoned = await query(
    `UPDATE scheduled_emails se SET
        status = 'abandoned', locked_by = NULL, lease_expires_at = NULL,
        last_error = 'reaped: died after dispatch, at-most-once (not retried)', updated_at = now()
     WHERE se.status = 'sending' AND se.lease_expires_at < now() AND se.dispatch_started_at IS NOT NULL
       AND NOT (SELECT supports_idempotency FROM mailboxes m WHERE m.id = se.mailbox_id)`,
  );
  if (toAbandoned.rowCount) inc('reaped_abandoned', toAbandoned.rowCount);

  if (requeued.rowCount || toUnknown.rowCount || toAbandoned.rowCount) {
    logger.warn(
      { requeued: requeued.rowCount, toUnknown: toUnknown.rowCount, toAbandoned: toAbandoned.rowCount },
      'reaper recovered orphaned leases',
    );
  }
}
