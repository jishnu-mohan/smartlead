import { query } from './db.js';

export type SlotResult =
  | { ok: true }
  | { ok: false; nextFreeAt: Date };

export async function claimSlot(mailboxId: number): Promise<SlotResult> {
  const granted = await query(
    `UPDATE mailboxes
        SET next_slot_at = GREATEST(COALESCE(next_slot_at, now()), now())
                           + (interval '1 hour' / GREATEST(hourly_limit - burst, 1))
      WHERE id = $1
        AND COALESCE(next_slot_at, now())
            <= now() + (interval '1 hour' / GREATEST(hourly_limit - burst, 1)) * burst
      RETURNING id`,
    [mailboxId],
  );
  if (granted.rowCount && granted.rowCount > 0) {
    return { ok: true };
  }

  const { rows } = await query<{ next_slot_at: Date | null }>(
    'SELECT next_slot_at FROM mailboxes WHERE id = $1',
    [mailboxId],
  );
  const nextFreeAt = rows[0]?.next_slot_at ?? new Date(Date.now() + 1_000);
  return { ok: false, nextFreeAt };
}
