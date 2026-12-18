import pg from 'pg';
import type { DecodeError, TransferRow } from './decoder.js';

export const pool = new pg.Pool({ connectionString: process.env.DATABASE_URL });

/** Checkpoint name of the live consumer; backfill `seed` reads it to end where live began. */
export const LIVE_STREAM = 'laserstream-transfers';

/** Mints to index. Ask the customer for the real list; these are the ones measured in the write-up. */
export const MINTS = new Set([
  'EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v', // USDC
  'Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB', // USDT
  '6p6xgHyF7AeE6TZkSmFsko444wqoP15icUSqi2jfGiPN', // TRUMP
  '2zMMhcVQEXDtdE6vsFS7S7D5oUodfJHE8vd1gnBouauv', // PENGU
]);

const COLS = [
  'slot', 'signature', 'ix_index', 'inner_index', 'mint', 'source', 'destination', 'source_owner',
  'destination_owner', 'authority', 'amount', 'decimals', 'fee', 'token_program', 'kind', 'source_path',
] as const;

/**
 * Idempotent bulk insert. Live, backfill and reconciliation can all write the same transfer;
 * the primary key makes every write after the first a no-op, so replays and retries are safe.
 */
export async function insertTransfers(client: pg.PoolClient, rows: TransferRow[], path: 'live' | 'backfill') {
  for (let i = 0; i < rows.length; i += 1000) {
    const chunk = rows.slice(i, i + 1000);
    const values: unknown[] = [];
    const tuples = chunk.map((r, j) => {
      values.push(r.slot, r.signature, r.ixIndex, r.innerIndex, r.mint, r.source, r.destination, r.sourceOwner,
        r.destinationOwner, r.authority, r.amount, r.decimals, r.fee, r.tokenProgram, r.kind, path);
      return `(${COLS.map((_, k) => `$${j * COLS.length + k + 1}`).join(',')})`;
    });
    await client.query(
      `INSERT INTO token_transfers (${COLS.join(',')}) VALUES ${tuples.join(',')} ON CONFLICT DO NOTHING`,
      values,
    );
  }
}

export async function upsertSlotTime(client: pg.PoolClient, slot: number, blockTime: number | null) {
  await client.query(
    `INSERT INTO slot_times (slot, block_time) VALUES ($1, to_timestamp($2))
     ON CONFLICT (slot) DO UPDATE SET block_time = COALESCE(slot_times.block_time, EXCLUDED.block_time)`,
    [slot, blockTime],
  );
}

/** Must match ensure_partition() in schema.sql. */
export const SLOTS_PER_PARTITION = 400_000;

/** Create every daily partition that slots [from, to] fall into (idempotent). */
export async function ensurePartitions(from: number, to: number) {
  const first = Math.floor(from / SLOTS_PER_PARTITION) * SLOTS_PER_PARTITION;
  for (let lo = first; lo <= to; lo += SLOTS_PER_PARTITION) {
    await pool.query('SELECT ensure_partition($1)', [lo]);
  }
}

export async function insertDecodeErrors(client: pg.PoolClient | pg.Pool, errors: DecodeError[], path: 'live' | 'backfill') {
  for (const e of errors) {
    await client.query(
      `INSERT INTO decode_errors (signature, slot, error, source_path) VALUES ($1, $2, $3, $4)
       ON CONFLICT (signature, source_path) DO UPDATE SET error = EXCLUDED.error, seen = now()`,
      [e.signature, e.slot, e.message, path],
    );
  }
}
