import { readdir, readFile } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';
import { pool, closePool } from '../db.js';
import { logger } from '../logger.js';

// Runs every .sql file in src/migrations in name order. The SQL is idempotent, so re-running is safe.
async function main(): Promise<void> {
  const dir = join(dirname(fileURLToPath(import.meta.url)), '..', 'migrations');
  const files = (await readdir(dir)).filter((f) => f.endsWith('.sql')).sort();

  for (const file of files) {
    const sql = await readFile(join(dir, file), 'utf8');
    logger.info({ file }, 'applying migration');
    await pool.query(sql);
  }
  logger.info({ count: files.length }, 'migrations applied');
}

main()
  .then(closePool)
  .catch(async (err) => {
    logger.error({ err }, 'migration failed');
    await closePool();
    process.exit(1);
  });
