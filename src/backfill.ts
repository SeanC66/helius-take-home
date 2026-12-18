/**
 * Backfill: fill the index from historical blocks.
 *
 *   tsx src/backfill.ts seed [days=30]        queue the N days before the live stream's start point
 *   tsx src/backfill.ts seed <from> <to>      queue an explicit range (e.g. a gap the live consumer reported)
 *   tsx src/backfill.ts work [concurrency=8]  claim ranges and process them until the queue is empty
 *   tsx src/backfill.ts requeue               put ranges marked `failed` back in the queue
 *
 * Start the live consumer FIRST: it records where it began, and `seed` backfills up to that
 * point, so no slot falls between the two.
 *
 * Run as many `work` processes as your rate limit allows. Ranges are claimed with
 * FOR UPDATE SKIP LOCKED; a worker keeps its claim alive with a heartbeat, and a range whose
 * worker stopped heartbeating is re-claimed after CLAIM_TIMEOUT (up to MAX_ATTEMPTS times).
 * Every write is idempotent, so a range processed twice produces the same rows.
 */
import os from 'node:os';
import { pathToFileURL } from 'node:url';
import { DecodeError, decodeTransfers, fromRpcJson, type RpcJsonTx, type TransferRow } from './decoder.js';
import { ensurePartitions, insertDecodeErrors, insertTransfers, LIVE_STREAM, MINTS, pool, SLOTS_PER_PARTITION, upsertSlotTime } from './db.js';
import { getBlock, rpc, RpcError, SLOT_MISSING_IN_STORAGE, SLOT_SKIPPED } from './rpc.js';

const RANGE_SIZE = 1_000; // slots per work item (~3.6 minutes of chain time)
// Measured Dec 2026: ~216 ms/slot (getBlockTime over 1M slots). Re-measure; slot time is not a protocol constant.
const SLOTS_PER_DAY = SLOTS_PER_PARTITION;
const CLAIM_TIMEOUT = process.env.BACKFILL_CLAIM_TIMEOUT ?? '10 minutes'; // no heartbeat for this long = worker presumed dead
const HEARTBEAT_MS = Number(process.env.BACKFILL_HEARTBEAT_MS ?? 60_000);  // must be well under CLAIM_TIMEOUT
const MAX_ATTEMPTS = 5;  // per range
const SLOT_ATTEMPTS = 3; // per listed block that getBlock won't return
const WORKER_ID = `${os.hostname()}:${process.pid}`;

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** Queue [from, to] in RANGE_SIZE pieces, newest first. Returns how many ranges were actually added. */
export async function seed(from: number, to: number, reason = 'initial'): Promise<number> {
  if (!Number.isSafeInteger(from) || !Number.isSafeInteger(to) || from < 0 || from > to) {
    throw new Error(`invalid slot range ${from}-${to}`);
  }
  // Newest first: recent data is what users query, and the oldest ranges are about to age out anyway.
  const ranges: [number, number][] = [];
  // Boundaries are aligned to multiples of RANGE_SIZE, so re-running seed with a later `to`
  // (the live checkpoint moves every second) re-adds only the edge range, not the whole backfill.
  for (let end = to; end >= from; ) {
    const start = Math.max(from, Math.floor(end / RANGE_SIZE) * RANGE_SIZE);
    ranges.push([start, end]);
    end = start - 1;
  }
  let added = 0;
  for (let i = 0; i < ranges.length; i += 5_000) {
    const batch = ranges.slice(i, i + 5_000);
    const res = await pool.query(
      `INSERT INTO backfill_ranges (start_slot, end_slot, reason)
       SELECT *, $3::text FROM unnest($1::bigint[], $2::bigint[]) ON CONFLICT DO NOTHING`,
      [batch.map((r) => r[0]), batch.map((r) => r[1]), reason],
    );
    added += res.rowCount ?? 0;
  }
  return added;
}

/** Re-queue ranges that exhausted their attempts (after fixing whatever made them fail). */
export async function requeue(): Promise<number> {
  const res = await pool.query(
    `UPDATE backfill_ranges SET status = 'pending', attempts = 0, claimed_by = NULL WHERE status = 'failed'`,
  );
  return res.rowCount ?? 0;
}

async function claim() {
  // A range whose worker died MAX_ATTEMPTS times is failed for an operator, not retried forever.
  await pool.query(
    `UPDATE backfill_ranges SET status = 'failed', last_error = 'worker stopped heartbeating; attempts exhausted'
     WHERE status = 'running' AND claimed_at < now() - $1::interval AND attempts >= $2`,
    [CLAIM_TIMEOUT, MAX_ATTEMPTS],
  );
  const { rows } = await pool.query<{ id: string; start_slot: string; end_slot: string; attempts: number }>(
    `UPDATE backfill_ranges SET status = 'running', claimed_by = $1, claimed_at = now(), attempts = attempts + 1
     WHERE id = (
       SELECT id FROM backfill_ranges
       WHERE status = 'pending'
          OR (status = 'running' AND claimed_at < now() - $2::interval AND attempts < $3)
       ORDER BY end_slot DESC
       FOR UPDATE SKIP LOCKED
       LIMIT 1)
     RETURNING id, start_slot, end_slot, attempts`,
    [WORKER_ID, CLAIM_TIMEOUT, MAX_ATTEMPTS],
  );
  return rows[0];
}

/** Fetch, decode and write one slot that getBlocks listed. Returns the number of transfers decoded. */
async function processSlot(slot: number): Promise<number> {
  let block;
  for (let attempt = 1; ; attempt++) {
    try {
      block = await getBlock<RpcJsonTx>(slot);
      break;
    } catch (e) {
      // getBlocks listed this slot, so "skipped" (-32007, which also means "missing due to ledger
      // jump") or "not in storage" (-32009) is a missing block, not an empty one.
      const noBlock = e instanceof RpcError && (e.code === SLOT_SKIPPED || e.code === SLOT_MISSING_IN_STORAGE);
      if (!noBlock) throw e;
      if (attempt < SLOT_ATTEMPTS) {
        await sleep(2_000 * attempt);
        continue;
      }
      await pool.query(
        `INSERT INTO missing_slots (slot, error) VALUES ($1, $2)
         ON CONFLICT (slot) DO UPDATE SET error = EXCLUDED.error, seen = now()`,
        [slot, (e as Error).message],
      );
      return 0;
    }
  }

  const rows: TransferRow[] = [];
  const decodeErrors: DecodeError[] = [];
  for (const tx of block.transactions) {
    try {
      rows.push(...decodeTransfers(fromRpcJson(tx, slot), MINTS));
    } catch (e) {
      if (!(e instanceof DecodeError)) throw e;
      decodeErrors.push(e); // dead-letter it; one odd transaction must not fail the whole range
    }
  }
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    await insertTransfers(client, rows, 'backfill');
    await upsertSlotTime(client, slot, block.blockTime);
    await insertDecodeErrors(client, decodeErrors, 'backfill');
    await client.query('DELETE FROM missing_slots WHERE slot = $1', [slot]); // recovered on a later run
    await client.query('COMMIT');
  } catch (e) {
    await client.query('ROLLBACK');
    throw e;
  } finally {
    client.release();
  }
  return rows.length;
}

async function processRange(start: number, end: number, concurrency: number, lost: () => boolean) {
  // getBlocks lists the slots that actually produced a block, so skipped slots cost nothing.
  const slots = await rpc<number[]>('getBlocks', [start, end, { commitment: 'finalized' }]);
  let next = 0, transfers = 0, stop = false;
  const lane = async () => {
    while (!stop && next < slots.length) {
      if (lost()) throw new Error('claim lost to another worker');
      try {
        const n = await processSlot(slots[next++]!); // (not `transfers += await …`: that loses updates across lanes)
        transfers += n;
      } catch (e) {
        stop = true; // stop the other lanes instead of letting them keep fetching
        throw e;
      }
    }
  };
  // allSettled: return only once every lane has stopped, so a retry never overlaps this attempt.
  const results = await Promise.allSettled(Array.from({ length: concurrency }, lane));
  const failure = results.find((r): r is PromiseRejectedResult => r.status === 'rejected');
  if (failure) throw failure.reason;
  return { blocks: slots.length, transfers };
}

export async function work(concurrency: number) {
  for (let item = await claim(); item; item = await claim()) {
    const [start, end] = [Number(item.start_slot), Number(item.end_slot)];
    const t0 = Date.now();

    // Heartbeat: keep the claim alive while we work; notice if another worker took it over.
    let claimLost = false;
    const heartbeat = setInterval(async () => {
      const res = await pool
        .query(`UPDATE backfill_ranges SET claimed_at = now() WHERE id = $1 AND claimed_by = $2 AND status = 'running'`, [item.id, WORKER_ID])
        .catch(() => null);
      if (res && res.rowCount === 0) claimLost = true;
    }, HEARTBEAT_MS);

    // Only update the range if we still own it, so a stale worker can't overwrite a newer one's result.
    const finish = (status: string, error: string | null) =>
      pool.query(
        `UPDATE backfill_ranges SET status = $3, last_error = $4 WHERE id = $1 AND claimed_by = $2 AND status = 'running'`,
        [item.id, WORKER_ID, status, error],
      );
    try {
      await ensurePartitions(start, end);
      const { blocks, transfers } = await processRange(start, end, concurrency, () => claimLost);
      const res = await finish('done', null);
      console.log(`[${start}-${end}] ${blocks} blocks, ${transfers} transfers decoded in ${((Date.now() - t0) / 1000).toFixed(1)}s` +
        (res.rowCount === 0 ? ' (claim lost; another worker owns this range)' : ''));
    } catch (e) {
      // Deterministic RPC errors (bad params, unsupported version, ...) won't fix themselves: fail now.
      const permanent = e instanceof RpcError;
      const status = permanent || item.attempts >= MAX_ATTEMPTS ? 'failed' : 'pending';
      await finish(status, String(e));
      console.error(`[${start}-${end}] ${status}: ${e}`);
    } finally {
      clearInterval(heartbeat);
    }
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const [cmd, a, b] = process.argv.slice(2);
  const finalized = () => rpc<number>('getSlot', [{ commitment: 'finalized' }]);
  if (cmd === 'seed') {
    let from: number, to: number;
    if (b !== undefined) {
      [from, to] = [Number(a), Number(b)];
      const tip = await finalized();
      if (to > tip) {
        console.warn(`end slot ${to} is past the finalized tip; clamping to ${tip}`);
        to = tip;
      }
    } else {
      // End where the live stream began, so the two paths meet with no gap between them.
      const { rows } = await pool.query<{ slot: string }>(`SELECT slot FROM checkpoints WHERE stream = $1`, [LIVE_STREAM]);
      if (rows[0]) to = Number(rows[0].slot);
      else {
        to = await finalized();
        console.warn(`live consumer hasn't started; backfilling to the current tip (${to}). Start live first to avoid a gap.`);
      }
      from = to - Number(a ?? 30) * SLOTS_PER_DAY;
    }
    const added = await seed(from, to, b !== undefined ? 'gap' : 'initial');
    console.log(`queued ${added} new ranges for slots ${from}-${to}` + (added === 0 ? ' (all already queued; use `requeue` for failed ones)' : ''));
  } else if (cmd === 'work') {
    await work(Number(a ?? 8));
  } else if (cmd === 'requeue') {
    console.log(`re-queued ${await requeue()} failed ranges`);
  } else {
    console.error('usage: backfill.ts seed [days] | seed <from> <to> | work [concurrency] | requeue');
    process.exitCode = 2;
  }
  await pool.end();
}
