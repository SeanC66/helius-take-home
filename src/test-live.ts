/**
 * Live-path test without a Laserstream connection: real blocks from RPC are converted into
 * Laserstream's SubscribeUpdate shape (bytes as Buffer, u64 as string, as the SDK delivers them)
 * and fed through LiveIndexer. The rows must equal what the backfill path stored for the same
 * slots (compare with the query printed at the end).
 *
 *   DATABASE_URL=<empty db with schema> tsx src/test-live.ts <fromSlot> <toSlot>
 */
import bs58 from 'bs58';
import type { SubscribeUpdate } from 'helius-laserstream';
import type { RpcJsonTx } from './decoder.js';
import { pool } from './db.js';
import { LiveIndexer, STREAM } from './live.js';
import { getBlock, rpc } from './rpc.js';

const b = (s: string) => Buffer.from(bs58.decode(s));
const ix = (i: { programIdIndex: number; accounts: number[]; data: string }) => ({
  programIdIndex: i.programIdIndex,
  accounts: Buffer.from(i.accounts),
  data: b(i.data),
});

function toGrpcUpdate(tx: RpcJsonTx, slot: number): SubscribeUpdate {
  const meta = tx.meta!;
  const bal = (x: { accountIndex: number; mint: string; owner?: string; uiTokenAmount: { decimals: number } }) => ({
    accountIndex: x.accountIndex, mint: x.mint, owner: x.owner ?? '', uiTokenAmount: { decimals: x.uiTokenAmount.decimals },
  });
  return {
    filters: ['transfers'],
    transaction: {
      slot: String(slot),
      transaction: {
        signature: b(tx.transaction.signatures[0]!),
        transaction: { message: { accountKeys: tx.transaction.message.accountKeys.map(b), instructions: tx.transaction.message.instructions.map(ix) } },
        meta: {
          err: meta.err === null ? null : { err: Buffer.from('x') },
          loadedWritableAddresses: (meta.loadedAddresses?.writable ?? []).map(b),
          loadedReadonlyAddresses: (meta.loadedAddresses?.readonly ?? []).map(b),
          innerInstructions: (meta.innerInstructions ?? []).map((g) => ({ index: g.index, instructions: g.instructions.map(ix) })),
          preTokenBalances: (meta.preTokenBalances ?? []).map(bal),
          postTokenBalances: (meta.postTokenBalances ?? []).map(bal),
        },
      },
    },
  } as unknown as SubscribeUpdate;
}

const [from, to] = process.argv.slice(2).map(Number) as [number, number];
const slots = await rpc<number[]>('getBlocks', [from, to, { commitment: 'finalized' }]);
const indexer = new LiveIndexer(pool);

// Feed two slots at a time with their transactions interleaved, to mimic out-of-order delivery.
for (let i = 0; i < slots.length; i += 2) {
  const pair = await Promise.all(slots.slice(i, i + 2).map(async (s) => ({ s, block: await getBlock<RpcJsonTx>(s) })));
  const updates = pair.flatMap(({ s, block }) => block.transactions.map((tx) => toGrpcUpdate(tx, s)));
  for (let k = 0; k < updates.length; k += 2) indexer.handle(updates[k]!);
  for (let k = 1; k < updates.length; k += 2) indexer.handle(updates[k]!);
  for (const { s, block } of pair) {
    indexer.handle({ filters: ['blockTimes'], blockMeta: { slot: String(s), blockTime: { timestamp: String(block.blockTime) } } } as unknown as SubscribeUpdate);
  }
  if (i % 20 === 0) await indexer.flush();
}
await indexer.flush();

const { rows } = await pool.query(
  `SELECT (SELECT count(*) FROM token_transfers) AS rows, (SELECT slot FROM checkpoints WHERE stream = $1) AS checkpoint,
          (SELECT count(*) FROM slot_times) AS slot_times`, [STREAM]);
console.log(`fed ${slots.length} blocks; live path stored`, rows[0], `; expected checkpoint ${slots.at(-1)! - 64}`);
await pool.end();
