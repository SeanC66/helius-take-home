/**
 * Cross-checks decodeTransfers (raw instruction bytes) against the RPC node's own
 * jsonParsed decoding of the same blocks. Every transfer, of every mint, must match on
 * position, mint, source, destination, authority, amount and kind.
 *
 *   HELIUS_API_KEY=... npx tsx src/test-decoder.ts [blocks=10]
 */
import { decodeTransfers, fromRpcJson, type RpcJsonTx, type TransferRow } from './decoder.js';
import { getBlock, rpc, RpcError, SLOT_SKIPPED } from './rpc.js';

type ParsedIx = { program?: string; programId: string; parsed?: { type?: string; info?: Record<string, unknown> } };
type ParsedTx = {
  transaction: { signatures: string[]; message: { accountKeys: { pubkey: string }[]; instructions: ParsedIx[] } };
  meta: {
    err: unknown;
    innerInstructions?: { index: number; instructions: ParsedIx[] }[];
    preTokenBalances?: { accountIndex: number; mint: string }[];
    postTokenBalances?: { accountIndex: number; mint: string }[];
  };
};

const KINDS: Record<string, TransferRow['kind']> = {
  transfer: 'transfer',
  transferChecked: 'transferChecked',
  transferCheckedWithFee: 'transferCheckedWithFee',
};

/** Oracle: the same rows, built from the node's jsonParsed output. */
function oracle(tx: ParsedTx): Map<string, string> {
  const out = new Map<string, string>();
  if (tx.meta.err !== null) return out;
  const keys = tx.transaction.message.accountKeys.map((k) => k.pubkey);
  const mintOf = new Map<string, string>();
  for (const b of [...(tx.meta.preTokenBalances ?? []), ...(tx.meta.postTokenBalances ?? [])]) mintOf.set(keys[b.accountIndex]!, b.mint);
  const allIx = [...tx.transaction.message.instructions, ...(tx.meta.innerInstructions ?? []).flatMap((g) => g.instructions)];
  for (const ix of allIx) {
    const info = ix.parsed?.info;
    if (ix.parsed?.type?.startsWith('initializeAccount') && info && !mintOf.has(info.account as string)) {
      mintOf.set(info.account as string, info.mint as string);
    }
  }
  const visit = (ix: ParsedIx, i: number, j: number) => {
    if (ix.program !== 'spl-token' && ix.program !== 'spl-token-2022') return;
    const kind = KINDS[ix.parsed?.type ?? ''];
    if (!kind) return;
    const info = ix.parsed!.info!;
    const amount = (info.amount ?? (info.tokenAmount as { amount: string } | undefined)?.amount) as string;
    const mint = (info.mint as string | undefined) ?? mintOf.get(info.source as string) ?? mintOf.get(info.destination as string);
    const authority = info.authority ?? info.multisigAuthority;
    out.set(`${tx.transaction.signatures[0]}:${i}:${j}`, [kind, mint, info.source, info.destination, authority, amount].join('|'));
  };
  tx.transaction.message.instructions.forEach((ix, i) => visit(ix, i, -1));
  for (const g of tx.meta.innerInstructions ?? []) g.instructions.forEach((ix, j) => visit(ix, g.index, j));
  return out;
}

// Regression: a transfer between token accounts created and closed inside the same tx,
// so neither account has a pre/post token balance (mint must come from InitializeAccount).
{
  const sig = '4q8ATvoYAPDw4LXWMUacix8HauFA2N8kH1DEuei5v5cVngbG8rkgbbsDkhEWZw2LGqLPDdfgpTRzSmufGREGJCho';
  const tx = await rpc<RpcJsonTx & { slot: number }>('getTransaction', [sig, { encoding: 'json', maxSupportedTransactionVersion: 1 }]);
  const rows = decodeTransfers(fromRpcJson(tx, tx.slot), new Set(['So11111111111111111111111111111111111111112']));
  // The tx is a flash-loan round trip with 5 wSOL transfers; the top-level one at index 8 is the case under test.
  const target = rows.find((r) => r.ixIndex === 8 && r.innerIndex === -1);
  const ok = rows.length === 5 && target?.amount === '7600' && target.decimals === 9;
  console.log(`regression ${sig.slice(0, 8)}… (temporary wSOL account): ${ok ? 'ok' : 'FAILED ' + JSON.stringify(rows)}`);
  if (!ok) process.exit(1);
}

const n = Number(process.argv[2] ?? 10);
let slot = await rpc<number>('getSlot', [{ commitment: 'finalized' }]);
let checked = 0, transfers = 0, plain = 0, inner = 0, mismatches = 0;

while (checked < n) {
  slot -= 37;
  let raw, parsed;
  try {
    [raw, parsed] = await Promise.all([getBlock<RpcJsonTx>(slot, 'json'), getBlock<ParsedTx>(slot, 'jsonParsed')]);
  } catch (e) {
    if (e instanceof RpcError && e.code === SLOT_SKIPPED) continue;
    throw e;
  }
  checked++;
  const expected = new Map<string, string>();
  for (const tx of parsed.transactions) for (const [k, v] of oracle(tx)) expected.set(k, v);

  const allMints = new Set([...expected.values()].map((v) => v.split('|')[1]!));
  const actual = new Map<string, string>();
  for (const tx of raw.transactions) {
    for (const r of decodeTransfers(fromRpcJson(tx, slot), allMints)) {
      actual.set(`${r.signature}:${r.ixIndex}:${r.innerIndex}`, [r.kind, r.mint, r.source, r.destination, r.authority, r.amount].join('|'));
      transfers++;
      if (r.kind === 'transfer') plain++;
      if (r.innerIndex >= 0) inner++;
    }
  }
  for (const k of new Set([...expected.keys(), ...actual.keys()])) {
    if (expected.get(k) !== actual.get(k)) {
      mismatches++;
      if (mismatches <= 5) console.error('MISMATCH', k, '\n  node:   ', expected.get(k), '\n  decoder:', actual.get(k));
    }
  }
  console.log(`slot ${slot}: ${actual.size} transfers decoded, node parsed ${expected.size}`);
}

console.log(`\n${checked} blocks, ${transfers} transfers (${plain} plain Transfer, ${inner} inner), ${mismatches} mismatches`);
process.exit(mismatches === 0 ? 0 : 1);
