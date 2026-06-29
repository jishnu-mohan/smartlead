#!/usr/bin/env bash
# Local chaos test WITHOUT Docker: migrate + seed, launch N workers, kill -9 some
# mid-run, wait for the rest to drain, then assert the guarantees.
#
# Usage: DATABASE_URL=postgres://... bash scripts/chaos.sh [NUM_WORKERS]
# Requires a reachable Postgres (set DATABASE_URL, or run the one from docker-compose).
set -euo pipefail
cd "$(dirname "$0")/.."

WORKERS="${1:-5}"
KILL_COUNT="${KILL_COUNT:-2}"
RUN_SECONDS="${RUN_SECONDS:-45}"

echo "==> migrate + seed"
npx tsx src/scripts/migrate.ts
npx tsx src/scripts/seed.ts

echo "==> launching $WORKERS workers"
pids=()
for i in $(seq 1 "$WORKERS"); do
  WORKER_ID="w$i" npx tsx src/index.ts &
  pids+=("$!")
done

# Let them get going, then hard-kill a few to exercise crash recovery.
sleep 8
echo "==> kill -9 the first $KILL_COUNT workers"
for i in $(seq 0 $((KILL_COUNT - 1))); do
  kill -9 "${pids[$i]}" 2>/dev/null || true
  echo "   killed pid ${pids[$i]}"
done

echo "==> draining (up to ${RUN_SECONDS}s), then SIGTERM survivors"
sleep "$RUN_SECONDS"
for p in "${pids[@]}"; do kill -TERM "$p" 2>/dev/null || true; done
wait 2>/dev/null || true

echo "==> verify"
npx tsx src/scripts/verify.ts
