import 'dotenv/config'; 
import { randomUUID } from 'node:crypto';

function str(name: string, def: string): string {
  return process.env[name] ?? def;
}
function num(name: string, def: number): number {
  const v = process.env[name];
  if (v === undefined || v === '') return def;
  const n = Number(v);
  if (Number.isNaN(n)) throw new Error(`Env ${name} must be a number, got "${v}"`);
  return n;
}

export const config = {
  databaseUrl: str('DATABASE_URL', 'postgres://postgres:postgres@localhost:5432/sendworker'),
  workerId: str('WORKER_ID', `worker-${process.pid}-${randomUUID().slice(0, 8)}`),

  batchSize: num('BATCH_SIZE', 100),
  pollIntervalMs: num('POLL_INTERVAL_MS', 200),
  sendConcurrency: num('SEND_CONCURRENCY', 20),

  leaseTtlMs: num('LEASE_TTL_MS', 30_000),
  reaperIntervalMs: num('REAPER_INTERVAL_MS', 5_000),
  drainTimeoutMs: num('DRAIN_TIMEOUT_MS', 25_000),

  maxAttempts: num('MAX_ATTEMPTS', 3),
  backoffBaseMs: num('BACKOFF_BASE_MS', 1_000),
  backoffCapMs: num('BACKOFF_CAP_MS', 30_000),
  throttleCooldownMs: num('THROTTLE_COOLDOWN_MS', 60_000),

  metricsPort: num('METRICS_PORT', 0), // 0 = disabled
  summaryIntervalMs: num('SUMMARY_INTERVAL_MS', 5_000),
  logLevel: str('LOG_LEVEL', 'info'),

  provider: {
    minLatencyMs: num('PROVIDER_MIN_LATENCY_MS', 50),
    maxLatencyMs: num('PROVIDER_MAX_LATENCY_MS', 250),
    rateSuccess: num('PROVIDER_RATE_SUCCESS', 0.8),
    rateTransient: num('PROVIDER_RATE_TRANSIENT', 0.12),
    rateThrottled: num('PROVIDER_RATE_THROTTLED', 0.05),
    rateBounce: num('PROVIDER_RATE_BOUNCE', 0.03),
    rateAmbiguous: num('PROVIDER_RATE_AMBIGUOUS', 0.01),
    ambiguousTimeoutMs: num('PROVIDER_AMBIGUOUS_TIMEOUT_MS', 500),
  },

  seed: {
    numEmails: num('NUM_EMAILS', 10_000),
    numCampaigns: num('NUM_CAMPAIGNS', 10),
    numMailboxes: num('NUM_MAILBOXES', 50),
    hourlyLimit: num('HOURLY_LIMIT', 50),
    burst: num('BURST', 0), // sends allowed back-to-back; reserved from hourly_limit (0 = paced)
    dueRatio: num('DUE_RATIO', 0.9),
    idempotencyRatio: num('IDEMPOTENCY_RATIO', 0.3),
  },
} as const;

export type Config = typeof config;
