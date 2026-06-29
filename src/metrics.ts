import { createServer, type Server } from 'node:http';
import { config } from './config.js';
import { logger } from './logger.js';

type Counter =
  | 'claimed'
  | 'sent'
  | 'deduped'
  | 'retried'
  | 'throttled'
  | 'dead'
  | 'unknown'
  | 'abandoned'
  | 'deferred_rate_limit'
  | 'reaped_requeued'
  | 'reaped_unknown'
  | 'reaped_abandoned';

const counters: Record<Counter, number> = {
  claimed: 0,
  sent: 0,
  deduped: 0,
  retried: 0,
  throttled: 0,
  dead: 0,
  unknown: 0,
  abandoned: 0,
  deferred_rate_limit: 0,
  reaped_requeued: 0,
  reaped_unknown: 0,
  reaped_abandoned: 0,
};

const startedAt = Date.now();

export function inc(c: Counter, n = 1): void {
  counters[c] += n;
}

export function snapshot() {
  const elapsedSec = (Date.now() - startedAt) / 1000;
  return {
    ...counters,
    uptime_sec: Math.round(elapsedSec),
    throughput_sent_per_sec: elapsedSec > 0 ? +(counters.sent / elapsedSec).toFixed(2) : 0,
  };
}

export function logSummary(): void {
  logger.info({ metrics: snapshot() }, 'summary');
}

export function startMetricsServer(): Server | null {
  if (config.metricsPort <= 0) return null;
  const server = createServer((req, res) => {
    if (req.url === '/metrics') {
      const lines = Object.entries(snapshot()).map(([k, v]) => `send_worker_${k} ${v}`);
      res.writeHead(200, { 'content-type': 'text/plain' });
      res.end(lines.join('\n') + '\n');
    } else {
      res.writeHead(404);
      res.end();
    }
  });
  server.listen(config.metricsPort, () => {
    logger.info({ port: config.metricsPort }, 'metrics endpoint listening on /metrics');
  });
  return server;
}
