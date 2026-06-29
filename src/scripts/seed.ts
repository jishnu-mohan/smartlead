import { pool, closePool } from '../db.js';
import { config } from '../config.js';
import { logger } from '../logger.js';

// Seeds mailboxes + pending emails. All sizes come from env, so a larger seed needs no code change.
async function main(): Promise<void> {
  const { numEmails, numCampaigns, numMailboxes, hourlyLimit, burst, dueRatio, idempotencyRatio } =
    config.seed;
  logger.info(
    { numEmails, numCampaigns, numMailboxes, hourlyLimit, burst, dueRatio, idempotencyRatio },
    'seeding',
  );

  await pool.query(
    'TRUNCATE scheduled_emails, provider_accepted, provider_sends, mailboxes RESTART IDENTITY CASCADE',
  );

  // Varied caps + idempotency support per mailbox so per-mailbox behaviour shows in a run.
  const capMultipliers = [1, 0.8, 0.6];
  const mbValues: string[] = [];
  const mbParams: unknown[] = [];
  for (let i = 1; i <= numMailboxes; i++) {
    const cap = Math.floor(hourlyLimit * capMultipliers[(i - 1) % capMultipliers.length]!);
    const mbBurst = Math.min(burst, Math.max(0, cap - 1)); // burst must stay below the cap
    const supportsIdempotency = (i - 1) % 10 < Math.round(idempotencyRatio * 10);
    mbParams.push(i, `mailbox${i}@example.com`, cap, mbBurst, supportsIdempotency);
    const b = (i - 1) * 5;
    mbValues.push(`($${b + 1}, $${b + 2}, $${b + 3}, $${b + 4}, $${b + 5})`);
  }
  await pool.query(
    `INSERT INTO mailboxes (id, email_address, hourly_limit, burst, supports_idempotency)
     VALUES ${mbValues.join(',')}`,
    mbParams,
  );

  // Insert in chunks to stay under Postgres's bind-parameter limit.
  const CHUNK = 1000;
  let inserted = 0;
  for (let start = 0; start < numEmails; start += CHUNK) {
    const end = Math.min(start + CHUNK, numEmails);
    const values: string[] = [];
    const params: unknown[] = [];
    let p = 0;
    for (let n = start; n < end; n++) {
      const campaignId = (n % numCampaigns) + 1;
      const mailboxId = (n % numMailboxes) + 1;
      const due = Math.random() < dueRatio;
      const scheduledAt = due
        ? new Date(Date.now() - Math.random() * 60_000)
        : new Date(Date.now() + Math.random() * 600_000);
      params.push(
        campaignId,
        mailboxId,
        `recipient${n + 1}@example.com`,
        `Hello from campaign ${campaignId}`,
        `Body for message ${n + 1}`,
        scheduledAt,
        scheduledAt,
        `em-${n + 1}`,
        config.maxAttempts,
      );
      values.push(
        `($${p + 1}, $${p + 2}, $${p + 3}, $${p + 4}, $${p + 5}, $${p + 6}, $${p + 7}, $${p + 8}, $${p + 9})`,
      );
      p += 9;
    }
    await pool.query(
      `INSERT INTO scheduled_emails
         (campaign_id, mailbox_id, to_address, subject, body, scheduled_at, next_attempt_at, idempotency_key, max_attempts)
       VALUES ${values.join(',')}`,
      params,
    );
    inserted += end - start;
    logger.info({ inserted, total: numEmails }, 'seed progress');
  }

  logger.info({ mailboxes: numMailboxes, emails: numEmails }, 'seed complete');
}

main()
  .then(closePool)
  .catch(async (err) => {
    logger.error({ err }, 'seed failed');
    await closePool();
    process.exit(1);
  });
