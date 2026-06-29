import { config } from './config.js';
import { closePool, waitForDb } from './db.js';
import { logger } from './logger.js';
import { startMetricsServer, logSummary } from './metrics.js';
import { runReaperOnce } from './reaper.js';
import { Worker } from './worker.js';

async function main(): Promise<void> {
  await waitForDb();
  const worker = new Worker();
  const metricsServer = startMetricsServer();

  const reaperTimer = setInterval(() => {
    runReaperOnce().catch((err) => logger.error({ err }, 'reaper sweep failed'));
  }, config.reaperIntervalMs);

  const summaryTimer = setInterval(logSummary, config.summaryIntervalMs);

  let shuttingDown = false;
  const shutdown = async (signal: string): Promise<void> => {
    if (shuttingDown) return;
    shuttingDown = true;
    logger.info({ signal }, 'shutdown signal received, draining gracefully');
    worker.beginDrain();
    clearInterval(reaperTimer);
    clearInterval(summaryTimer);
    try {
      await worker.drain();
    } finally {
      metricsServer?.close();
      logSummary();
      await closePool();
      logger.info('shutdown complete');
      process.exit(0);
    }
  };

  process.on('SIGTERM', () => void shutdown('SIGTERM'));
  process.on('SIGINT', () => void shutdown('SIGINT'));

  await worker.run(); // returns once draining
}

main().catch(async (err) => {
  logger.error({ err }, 'fatal');
  await closePool().catch(() => {});
  process.exit(1);
});
