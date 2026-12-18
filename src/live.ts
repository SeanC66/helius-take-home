/**
 * Live ingestion: Laserstream (gRPC) → token_transfers, with a durable checkpoint.
 *
 *   HELIUS_API_KEY=... LASERSTREAM_ENDPOINT=https://laserstream-mainnet-<region>.helius-rpc.com tsx src/live.ts
 *
 * Run it under a supervisor (systemd, Kubernetes) that restarts it when it exits.
 * Start this BEFORE the backfill: on first run it records its starting slot as the checkpoint,
 * and `backfill.ts seed` backfills up to exactly that slot.
 *
 * Recovery model:
 *   - Short disconnects: the SDK reconnects and replays from the last slot it saw.
 *   - Process restarts: we resume from our own checkpoint with `fromSlot`.
 *   - A transaction that can't be decoded: written to `decode_errors` (dead letter), not a crash.
 *   - Outages longer than the replay window (~48h, varies by endpoint): we enqueue the
 *     missing slots for the backfill workers, then resume from the oldest replayable slot.
 * Writes are idempotent, so replaying slots we already stored is harmless.
 */
import { pathToFileURL } from 'node:url';
import {
  CommitmentLevel,
  LaserstreamClient,
  subscribe,
  type LaserstreamConfig,
  type SubscribeRequest,
  type SubscribeUpdate,
} from 'helius-laserstream';
import type pg from 'pg';
import { seed } from './backfill.js';
import { DecodeError, decodeTransfers, fromGrpc, type GrpcTxUpdate, type TransferRow } from './decoder.js';
import { ensurePartitions, insertDecodeErrors, insertTransfers, LIVE_STREAM, MINTS, pool, SLOTS_PER_PARTITION, upsertSlotTime } from './db.js';

export const STREAM = LIVE_STREAM;

/**
 * The checkpoint trails the newest slot seen by this margin (~14s of chain time).
 * Updates arrive roughly in slot order, but not strictly. We assume no update arrives more
 * than 64 slots late; resuming a little early only re-delivers transfers we already have,
 * which the primary key absorbs. The backfill's reconcile ranges are the safety net if the
 * assumption is ever wrong.
 */
const CHECKPOINT_MARGIN = 64;

export class LiveIndexer {
  private rows: TransferRow[] = [];
  private slotTimes = new Map<number, number | null>();
  private decodeErrors: DecodeError[] = [];
  private maxSlot = 0;
  private unparsed = 0;
  private readonly runId = Date.now().toString(36); // keeps dead-letter keys unique across restarts
  private flushing: Promise<void> = Promise.resolve();

  constructor(private readonly db: pg.Pool) {}

  get newestSlot() {
    return this.maxSlot;
  }

  /** Never throws: a transaction that can't be decoded is dead-lettered, not allowed to crash the stream. */
  handle(update: SubscribeUpdate) {
    if (update.transaction) {
      const slot = Number(update.transaction.slot);
      this.maxSlot = Math.max(this.maxSlot, slot);
      try {
        this.rows.push(...decodeTransfers(fromGrpc(update.transaction as GrpcTxUpdate), MINTS));
      } catch (e) {
        this.decodeErrors.push(e instanceof DecodeError ? e : new DecodeError(`unparsed:${slot}:${this.runId}:${++this.unparsed}`, slot, String(e)));
      }
    } else if (update.blockMeta) {
      const ts = update.blockMeta.blockTime?.timestamp;
      this.slotTimes.set(Number(update.blockMeta.slot), ts == null ? null : Number(ts));
    }
  }

  /** Write buffered rows and advance the checkpoint in ONE database transaction. Serialized. */
  flush(): Promise<void> {
    // `.catch` first: one failed flush must not leave the chain rejected and block every later flush.
    this.flushing = this.flushing.catch(() => {}).then(() => this.flushOnce());
    return this.flushing;
  }

  private async flushOnce() {
    // Swap buffers synchronously so updates arriving during the write go to the next batch.
    const rows = this.rows, slotTimes = this.slotTimes, errors = this.decodeErrors, upTo = this.maxSlot - CHECKPOINT_MARGIN;
    this.rows = [];
    this.slotTimes = new Map();
    this.decodeErrors = [];
    if (rows.length === 0 && slotTimes.size === 0 && errors.length === 0) return;

    let client: pg.PoolClient | undefined;
    try {
      client = await this.db.connect();
      await client.query('BEGIN');
      await insertTransfers(client, rows, 'live');
      for (const [slot, t] of slotTimes) await upsertSlotTime(client, slot, t);
      await insertDecodeErrors(client, errors, 'live');
      if (upTo > 0) {
        await client.query(
          `INSERT INTO checkpoints (stream, slot) VALUES ($1, $2)
           ON CONFLICT (stream) DO UPDATE SET slot = GREATEST(checkpoints.slot, EXCLUDED.slot), updated_at = now()`,
          [STREAM, upTo],
        );
      }
      await client.query('COMMIT');
    } catch (e) {
      await client?.query('ROLLBACK').catch(() => {});
      // Put the batch back so a retry (or a final flush on shutdown) still writes it.
      this.rows = rows.concat(this.rows);
      for (const [slot, t] of this.slotTimes) slotTimes.set(slot, t);
      this.slotTimes = slotTimes;
      this.decodeErrors = errors.concat(this.decodeErrors);
      throw e;
    } finally {
      client?.release();
    }
  }
}

async function readCheckpoint(): Promise<number | undefined> {
  const { rows } = await pool.query<{ slot: string }>(`SELECT slot FROM checkpoints WHERE stream = $1`, [STREAM]);
  return rows[0] ? Number(rows[0].slot) : undefined;
}

/** Decide where to resume, and hand any slots Laserstream can no longer replay to the backfill queue. */
async function resumeSlot(config: LaserstreamConfig): Promise<number> {
  const client = new LaserstreamClient(config);
  try {
    const checkpoint = await readCheckpoint();
    if (checkpoint === undefined) {
      // First run: start at the current finalized slot and record it right away, so
      // `backfill.ts seed` knows exactly where history ends and live begins.
      const start = Number((await client.getSlot(CommitmentLevel.FINALIZED)).slot);
      await pool.query(`INSERT INTO checkpoints (stream, slot) VALUES ($1, $2) ON CONFLICT DO NOTHING`, [STREAM, start]);
      return start;
    }
    const { firstAvailable } = await client.subscribeReplayInfo();
    if (firstAvailable == null) throw new Error('endpoint reported no replay data; refusing to start with an unknown gap');
    const floor = Number(firstAvailable);
    if (checkpoint >= floor) return checkpoint;
    const queued = await seed(checkpoint, floor - 1, 'gap');
    console.warn(`outage exceeded replay window: slots ${checkpoint}-${floor - 1} queued for backfill (${queued} ranges)`);
    return floor;
  } finally {
    client.close();
  }
}

async function main() {
  const config: LaserstreamConfig = {
    apiKey: process.env.HELIUS_API_KEY!,
    endpoint: process.env.LASERSTREAM_ENDPOINT!,
    replay: true, // on reconnect, the SDK resumes from the last slot it delivered
  };
  const fromSlot = await resumeSlot(config);
  // Make sure today's and the next two days' partitions exist; re-checked hourly below.
  await ensurePartitions(fromSlot, fromSlot + 2 * SLOTS_PER_PARTITION);

  const request: SubscribeRequest = {
    transactions: {
      transfers: {
        accountInclude: [...MINTS],
        accountExclude: [],
        accountRequired: [],
        vote: false,
        failed: false, // failed txs moved no tokens
        // Match on the mints in pre/post token balances, not only on account keys. Without it,
        // plain SPL `Transfer`s (whose accounts never include the mint) are silently missed.
        matchMints: true,
      },
    },
    blocksMeta: { blockTimes: {} },
    // Finalized: on mainnet today it trails the newest slot by ~0-1 slots (measured), so there is
    // no freshness reason to accept confirmed data and handle the (rare) rollback that comes with it.
    commitment: CommitmentLevel.FINALIZED,
    fromSlot,
  };

  const indexer = new LiveIndexer(pool);
  const fail = async (err: unknown) => {
    console.error('stream ended:', err);
    await indexer.flush().catch(() => {});
    process.exit(1); // supervisor restarts → resumeSlot() handles any gap
  };

  // The SDK doesn't await this callback, so it must not throw or reject: handle() never does.
  const stream = await subscribe(config, request, (u) => indexer.handle(u), fail);
  const timer = setInterval(() => indexer.flush().catch(fail), 1_000);
  const partitions = setInterval(
    () => ensurePartitions(indexer.newestSlot, indexer.newestSlot + 2 * SLOTS_PER_PARTITION).catch(fail),
    3_600_000,
  );
  console.log(`streaming ${MINTS.size} mints from slot ${fromSlot}`);

  const shutdown = async () => {
    clearInterval(timer);
    clearInterval(partitions);
    stream.cancel();
    await indexer.flush();
    await pool.end();
    process.exit(0);
  };
  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) await main();
