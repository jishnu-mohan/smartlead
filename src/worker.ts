import { config } from './config.js';
import { query } from './db.js';
import { logger } from './logger.js';
import { inc } from './metrics.js';
import { claimBatch, type ClaimedEmail } from './claim.js';
import { claimSlot } from './rateLimiter.js';
import { send } from './provider.js';

function backoffMs(attempts: number): number {
  const factor = 1 << Math.min(30, Math.max(0, attempts - 1));
  const raw = Math.min(config.backoffCapMs, config.backoffBaseMs * factor);
  return Math.max(1, Math.floor(Math.random() * (raw + 1)));
}

export class Worker {
  private draining = false;
  private readonly inFlight = new Set<Promise<void>>();

  beginDrain(): void {
    this.draining = true;
  }

  async run(): Promise<void> {
    logger.info({ batchSize: config.batchSize, concurrency: config.sendConcurrency }, 'worker started');
    while (!this.draining) {
      const batch = await claimBatch();
      if (batch.length === 0) {
        await this.sleep(config.pollIntervalMs);
        continue;
      }
      inc('claimed', batch.length);
      await this.processBatch(batch);
    }
    logger.info('claim loop stopped (draining)');
  }

  async drain(): Promise<void> {
    logger.info({ inFlight: this.inFlight.size }, 'draining in-flight sends');
    const timeout = this.sleep(config.drainTimeoutMs).then(() => 'timeout' as const);
    await Promise.race([Promise.allSettled([...this.inFlight]), timeout]);

    const released = await query(
      `UPDATE scheduled_emails SET
          status = 'pending', locked_by = NULL, lease_expires_at = NULL, updated_at = now()
       WHERE locked_by = $1 AND status = 'sending' AND dispatch_started_at IS NULL`,
      [config.workerId],
    );
    logger.info({ released: released.rowCount ?? 0 }, 'drain complete');
  }

  private async processBatch(batch: ClaimedEmail[]): Promise<void> {
    const queue = [...batch];
    const runNext = async (): Promise<void> => {
      while (queue.length > 0) {
        const email = queue.shift()!;
        await this.processOne(email);
      }
    };
    const lanes = Array.from({ length: Math.min(config.sendConcurrency, batch.length) }, () => {
      const p = runNext();
      this.inFlight.add(p);
      p.finally(() => this.inFlight.delete(p));
      return p;
    });
    await Promise.allSettled(lanes);
  }

  private async processOne(email: ClaimedEmail): Promise<void> {
    try {
      const slot = await claimSlot(email.mailbox_id);
      if (!slot.ok) {
        await this.defer(email, slot.nextFreeAt, 'mailbox at rate limit');
        inc('deferred_rate_limit');
        return;
      }

      await query(
        `UPDATE scheduled_emails SET dispatch_started_at = now(), updated_at = now() WHERE id = $1`,
        [email.id],
      );

      const outcome = await send(
        {
          emailId: email.id,
          mailboxId: email.mailbox_id,
          to: email.to_address,
          subject: email.subject,
          body: email.body,
        },
        email.idempotency_key,
        email.supports_idempotency,
      );

      await this.settle(email, outcome);
    } catch (err) {
      logger.error({ err, emailId: email.id }, 'unexpected error processing email');
      await this.requeue(email, backoffMs(email.attempts), String(err)).catch(() => {});
    }
  }

  private async settle(email: ClaimedEmail, outcome: Awaited<ReturnType<typeof send>>): Promise<void> {
    switch (outcome.kind) {
      case 'sent': {
        await query(
          `UPDATE scheduled_emails SET
              status = 'sent', provider_message_id = $2, locked_by = NULL,
              lease_expires_at = NULL, last_error = NULL, updated_at = now()
           WHERE id = $1`,
          [email.id, outcome.providerMessageId],
        );
        inc('sent');
        if (outcome.deduped) inc('deduped');
        logger.info(
          { emailId: email.id, providerMessageId: outcome.providerMessageId, deduped: outcome.deduped },
          'sent',
        );
        return;
      }

      case 'transient': {
        await this.requeue(email, backoffMs(email.attempts), outcome.error);
        return;
      }

      case 'throttled': {
        await query(
          `UPDATE scheduled_emails SET
              next_attempt_at = greatest(next_attempt_at, now() + make_interval(secs => $2))
           WHERE mailbox_id = $1 AND status = 'pending'`,
          [email.mailbox_id, config.throttleCooldownMs / 1000],
        );
        await this.defer(email, new Date(Date.now() + config.throttleCooldownMs), outcome.error);
        inc('throttled');
        return;
      }

      case 'bounce': {
        await this.deadLetter(email, outcome.error);
        return;
      }

      case 'ambiguous': {
        if (email.supports_idempotency) {
          await query(
            `UPDATE scheduled_emails SET
                status = 'unknown', locked_by = NULL, lease_expires_at = NULL,
                next_attempt_at = now() + make_interval(secs => $2),
                last_error = $3, updated_at = now()
             WHERE id = $1`,
            [email.id, backoffMs(email.attempts) / 1000, outcome.error],
          );
          inc('unknown');
          logger.warn({ emailId: email.id }, 'ambiguous -> unknown (idempotent retry)');
        } else {
          await this.abandon(email, `at-most-once: ${outcome.error}`);
        }
        return;
      }
    }
  }

  private async requeue(email: ClaimedEmail, delayMs: number, error: string): Promise<void> {
    if (email.attempts >= email.max_attempts) {
      await this.deadLetter(email, `max attempts reached: ${error}`);
      return;
    }
    await query(
      `UPDATE scheduled_emails SET
          status = 'pending', locked_by = NULL, lease_expires_at = NULL,
          dispatch_started_at = NULL, next_attempt_at = now() + make_interval(secs => $2),
          last_error = $3, updated_at = now()
       WHERE id = $1`,
      [email.id, delayMs / 1000, error],
    );
    inc('retried');
    logger.warn({ emailId: email.id, attempts: email.attempts, delayMs, error }, 'retry scheduled');
  }

  private async defer(email: ClaimedEmail, nextAt: Date, reason: string): Promise<void> {
    await query(
      `UPDATE scheduled_emails SET
          status = 'pending', locked_by = NULL, lease_expires_at = NULL,
          dispatch_started_at = NULL, attempts = greatest(0, attempts - 1),
          next_attempt_at = $2, last_error = $3, updated_at = now()
       WHERE id = $1`,
      [email.id, nextAt, reason],
    );
  }

  private async deadLetter(email: ClaimedEmail, error: string): Promise<void> {
    await query(
      `UPDATE scheduled_emails SET
          status = 'dead', locked_by = NULL, lease_expires_at = NULL,
          last_error = $2, updated_at = now()
       WHERE id = $1`,
      [email.id, error],
    );
    inc('dead');
    logger.warn({ emailId: email.id, error }, 'dead-lettered');
  }

  private async abandon(email: ClaimedEmail, error: string): Promise<void> {
    await query(
      `UPDATE scheduled_emails SET
          status = 'abandoned', locked_by = NULL, lease_expires_at = NULL,
          last_error = $2, updated_at = now()
       WHERE id = $1`,
      [email.id, error],
    );
    inc('abandoned');
    logger.warn({ emailId: email.id, error }, 'abandoned (at-most-once, not retried)');
  }

  private sleep(ms: number): Promise<void> {
    return new Promise((r) => setTimeout(r, ms));
  }
}
