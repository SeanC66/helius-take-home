/**
 * Shared transfer decoder.
 *
 * Both ingestion paths (Laserstream live stream and getBlock backfill) convert
 * their transactions into `NormalizedTx` and then call `decodeTransfers`.
 * One decoder means the live and historical data can't disagree about what a
 * "transfer" is.
 */
import bs58 from 'bs58';

export const TOKEN_PROGRAM = 'TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA';
export const TOKEN_2022_PROGRAM = 'TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb';

// SPL Token instruction tags (first byte of instruction data).
const IX_TRANSFER = 3; //         [source, destination, authority]          amount:u64
const IX_TRANSFER_CHECKED = 12; // [source, mint, destination, authority]    amount:u64 decimals:u8
const IX_TRANSFER_FEE_EXT = 26; // Token-2022 TransferFee extension; sub-tag 1 = TransferCheckedWithFee
const TRANSFER_CHECKED_WITH_FEE = 1; // [source, mint, destination, authority] amount:u64 decimals:u8 fee:u64
// Account initialization: used to learn the mint/owner of token accounts that are created
// and closed inside the same transaction, which therefore have no pre/post token balance.
const IX_INITIALIZE_ACCOUNT = 1; //  [account, mint, owner, rent]
const IX_INITIALIZE_ACCOUNT2 = 16; // [account, mint, rent]   owner:pubkey in data
const IX_INITIALIZE_ACCOUNT3 = 18; // [account, mint]         owner:pubkey in data

export interface Ix {
  programIdIndex: number;
  accounts: number[];
  data: Uint8Array;
}

export interface TokenBalance {
  accountIndex: number;
  mint: string;
  owner?: string;
  decimals: number;
}

export interface NormalizedTx {
  signature: string;
  slot: number;
  /** Static keys, then address-lookup-table writable, then readonly. Indexes in Ix.accounts point here. */
  accountKeys: string[];
  instructions: Ix[];
  innerInstructions: { index: number; instructions: Ix[] }[];
  preTokenBalances: TokenBalance[];
  postTokenBalances: TokenBalance[];
  failed: boolean;
}

export type TransferKind = 'transfer' | 'transferChecked' | 'transferCheckedWithFee';

export interface TransferRow {
  signature: string;
  /** Position of the top-level instruction. */
  ixIndex: number;
  /** Position inside that instruction's inner (CPI) list; -1 when the transfer is the top-level instruction. */
  innerIndex: number;
  slot: number;
  mint: string;
  source: string;
  destination: string;
  sourceOwner: string | null;
  destinationOwner: string | null;
  authority: string;
  /** Raw u64 base units as a decimal string (don't route through JS number: it loses precision past 2^53). */
  amount: string;
  decimals: number;
  /** Token-2022 transfer fee withheld from the recipient, raw units; null when not applicable. */
  fee: string | null;
  tokenProgram: string;
  kind: TransferKind;
}

function readU64(data: Uint8Array, offset: number): string {
  return new DataView(data.buffer, data.byteOffset, data.byteLength).getBigUint64(offset, true).toString();
}

/**
 * Extract SPL Token / Token-2022 transfers of the given mints from one transaction.
 *
 * Two Solana details make this harder than it looks:
 *  1. Most transfers are inner instructions (CPIs) made by other programs (DEXs, aggregators),
 *     so inner instructions must be decoded, not just the top-level ones.
 *  2. A plain `Transfer` (tag 3) does not name its mint. The mint is recovered from the
 *     transaction's pre/post token balances, keyed by the source (or destination) account.
 */
/** Raised when a transaction that involves a tracked mint can't be decoded. Callers dead-letter it. */
export class DecodeError extends Error {
  constructor(readonly signature: string, readonly slot: number, message: string) {
    super(`${signature}: ${message}`);
  }
}

export function decodeTransfers(tx: NormalizedTx, mints: ReadonlySet<string>): TransferRow[] {
  if (tx.failed) return []; // failed txs are still included in blocks; their transfers never happened

  // Balances by token account. Pre and post are kept apart so the sender's owner comes from
  // before the transfer and the recipient's from after it (an owner can change mid-transaction).
  const preByAccount = new Map<string, TokenBalance>();
  const postByAccount = new Map<string, TokenBalance>();
  const decimalsByMint = new Map<string, number>();
  for (const [list, map] of [[tx.preTokenBalances, preByAccount], [tx.postTokenBalances, postByAccount]] as const) {
    for (const b of list) {
      const key = tx.accountKeys[b.accountIndex];
      if (key) map.set(key, b);
      decimalsByMint.set(b.mint, b.decimals);
    }
  }
  const balanceOf = (account: string) => preByAccount.get(account) ?? postByAccount.get(account);
  // Does this transaction touch a tracked mint at all? Decode failures elsewhere are not our problem.
  const touchesTracked = () =>
    [...decimalsByMint.keys()].some((m) => mints.has(m)) ||
    tx.accountKeys.some((k) => mints.has(k)) ||
    [...initialized.values()].some((i) => mints.has(i.mint));

  const isToken = (ix: Ix) => {
    const p = tx.accountKeys[ix.programIdIndex];
    return p === TOKEN_PROGRAM || p === TOKEN_2022_PROGRAM ? p : undefined;
  };
  const accountOf = (ix: Ix, i: number) => {
    const idx = ix.accounts[i];
    const key = idx === undefined ? undefined : tx.accountKeys[idx];
    if (key === undefined) throw new DecodeError(tx.signature, tx.slot, `instruction account ${i} out of range`);
    return key;
  };
  const allIxs = [...tx.instructions, ...tx.innerInstructions.flatMap((g) => g.instructions)];

  // Token accounts created inside this tx (e.g. temporary wrapped-SOL accounts that are closed
  // again before it ends) have no balance entries; their InitializeAccount instruction names the mint.
  const initialized = new Map<string, { mint: string; owner: string }>();
  for (const ix of allIxs) {
    if (!isToken(ix)) continue;
    const d = ix.data;
    if (d[0] === IX_INITIALIZE_ACCOUNT) initialized.set(accountOf(ix, 0), { mint: accountOf(ix, 1), owner: accountOf(ix, 2) });
    else if ((d[0] === IX_INITIALIZE_ACCOUNT2 || d[0] === IX_INITIALIZE_ACCOUNT3) && d.length >= 33) {
      initialized.set(accountOf(ix, 0), { mint: accountOf(ix, 1), owner: bs58.encode(d.subarray(1, 33)) });
    }
  }

  const rows: TransferRow[] = [];
  const visit = (ix: Ix, ixIndex: number, innerIndex: number) => {
    const program = isToken(ix);
    if (!program) return;
    const d = ix.data;
    const acct = (i: number) => accountOf(ix, i);

    let kind: TransferKind;
    let source: string, destination: string, authority: string, amount: string;
    let mint: string | undefined;
    let decimals: number | undefined;
    let fee: string | null = null;

    if (d[0] === IX_TRANSFER && d.length >= 9) {
      kind = 'transfer';
      [source, destination, authority] = [acct(0), acct(1), acct(2)];
      amount = readU64(d, 1);
    } else if (d[0] === IX_TRANSFER_CHECKED && d.length >= 10) {
      kind = 'transferChecked';
      [source, mint, destination, authority] = [acct(0), acct(1), acct(2), acct(3)];
      amount = readU64(d, 1);
      decimals = d[9];
    } else if (program === TOKEN_2022_PROGRAM && d[0] === IX_TRANSFER_FEE_EXT && d[1] === TRANSFER_CHECKED_WITH_FEE && d.length >= 19) {
      kind = 'transferCheckedWithFee';
      [source, mint, destination, authority] = [acct(0), acct(1), acct(2), acct(3)];
      amount = readU64(d, 2);
      decimals = d[10];
      fee = readU64(d, 11);
    } else {
      return; // mint, burn, approve, etc.: not transfers
    }

    const srcBal = balanceOf(source);
    const dstBal = balanceOf(destination);
    const srcInit = initialized.get(source);
    const dstInit = initialized.get(destination);
    mint ??= srcBal?.mint ?? dstBal?.mint ?? srcInit?.mint ?? dstInit?.mint;
    if (mint === undefined) {
      // Not seen in testing. If the tx involves a tracked token, fail loudly (the caller
      // dead-letters it) rather than silently drop a transfer we might care about.
      if (touchesTracked()) throw new DecodeError(tx.signature, tx.slot, `cannot resolve mint for ${kind} at ${ixIndex}/${innerIndex}`);
      return;
    }
    if (!mints.has(mint)) return;
    // Decimals come from the instruction (checked variants), else from a balance entry of the same mint.
    decimals ??= srcBal?.decimals ?? dstBal?.decimals ?? decimalsByMint.get(mint);
    if (decimals === undefined) throw new DecodeError(tx.signature, tx.slot, `cannot resolve decimals for ${mint}`);
    // Known limitation: a Token-2022 `TransferChecked` on a mint with the transfer-fee extension
    // still withholds a fee, which isn't in the instruction; `fee` is null then. None of the
    // tracked mints are Token-2022; add the mint's fee config if that changes.

    rows.push({
      signature: tx.signature,
      ixIndex,
      innerIndex,
      slot: tx.slot,
      mint,
      source,
      destination,
      sourceOwner: srcBal?.owner || srcInit?.owner || null, // balanceOf prefers the pre-transaction owner
      destinationOwner: (postByAccount.get(destination) ?? preByAccount.get(destination))?.owner || dstInit?.owner || null,
      authority,
      amount,
      decimals,
      fee,
      tokenProgram: program,
      kind,
    });
  };

  tx.instructions.forEach((ix, i) => visit(ix, i, -1));
  for (const group of tx.innerInstructions) {
    group.instructions.forEach((ix, j) => visit(ix, group.index, j));
  }
  return rows;
}

// ---------------------------------------------------------------------------
// Adapters: one per data source, each producing NormalizedTx.
// ---------------------------------------------------------------------------

/** Shape of a transaction from RPC `getBlock` with `encoding: "json"`. */
export interface RpcJsonTx {
  transaction: {
    signatures: string[];
    message: {
      accountKeys: string[];
      instructions: { programIdIndex: number; accounts: number[]; data: string }[];
    };
  };
  meta: {
    err: unknown;
    loadedAddresses?: { writable: string[]; readonly: string[] };
    innerInstructions?: { index: number; instructions: { programIdIndex: number; accounts: number[]; data: string }[] }[] | null;
    preTokenBalances?: RpcTokenBalance[] | null;
    postTokenBalances?: RpcTokenBalance[] | null;
  } | null;
}
interface RpcTokenBalance {
  accountIndex: number;
  mint: string;
  owner?: string;
  uiTokenAmount: { decimals: number };
}

export function fromRpcJson(tx: RpcJsonTx, slot: number): NormalizedTx {
  const meta = tx.meta;
  if (!meta) throw new Error(`tx ${tx.transaction.signatures[0]} has no meta`);
  const rpcIx = (ix: { programIdIndex: number; accounts: number[]; data: string }): Ix => ({
    programIdIndex: ix.programIdIndex,
    accounts: ix.accounts,
    data: bs58.decode(ix.data),
  });
  const bal = (b: RpcTokenBalance): TokenBalance => ({
    accountIndex: b.accountIndex,
    mint: b.mint,
    owner: b.owner,
    decimals: b.uiTokenAmount.decimals,
  });
  return {
    signature: tx.transaction.signatures[0]!,
    slot,
    accountKeys: [
      ...tx.transaction.message.accountKeys,
      ...(meta.loadedAddresses?.writable ?? []),
      ...(meta.loadedAddresses?.readonly ?? []),
    ],
    instructions: tx.transaction.message.instructions.map(rpcIx),
    innerInstructions: (meta.innerInstructions ?? []).map((g) => ({ index: g.index, instructions: g.instructions.map(rpcIx) })),
    preTokenBalances: (meta.preTokenBalances ?? []).map(bal),
    postTokenBalances: (meta.postTokenBalances ?? []).map(bal),
    failed: meta.err !== null && meta.err !== undefined,
  };
}

/** Minimal structural view of a Laserstream (Yellowstone gRPC) transaction update. */
export interface GrpcTxUpdate {
  slot: string | number;
  transaction?: {
    signature?: Uint8Array | null;
    transaction?: {
      message?: {
        accountKeys?: Uint8Array[] | null;
        instructions?: { programIdIndex?: number | null; accounts?: Uint8Array | null; data?: Uint8Array | null }[] | null;
      } | null;
    } | null;
    meta?: {
      err?: unknown;
      loadedWritableAddresses?: Uint8Array[] | null;
      loadedReadonlyAddresses?: Uint8Array[] | null;
      innerInstructions?: { index?: number | null; instructions?: { programIdIndex?: number | null; accounts?: Uint8Array | null; data?: Uint8Array | null }[] | null }[] | null;
      preTokenBalances?: GrpcTokenBalance[] | null;
      postTokenBalances?: GrpcTokenBalance[] | null;
    } | null;
  } | null;
}
interface GrpcTokenBalance {
  accountIndex?: number | null;
  mint?: string | null;
  owner?: string | null;
  uiTokenAmount?: { decimals?: number | null } | null;
}

export function fromGrpc(update: GrpcTxUpdate): NormalizedTx {
  const info = update.transaction;
  const msg = info?.transaction?.message;
  const meta = info?.meta;
  if (!info?.signature || !msg || !meta) throw new Error('incomplete transaction update');
  const grpcIx = (ix: { programIdIndex?: number | null; accounts?: Uint8Array | null; data?: Uint8Array | null }): Ix => ({
    programIdIndex: ix.programIdIndex ?? 0,
    accounts: Array.from(ix.accounts ?? []),
    data: ix.data ?? new Uint8Array(),
  });
  const bal = (b: GrpcTokenBalance): TokenBalance => ({
    accountIndex: b.accountIndex ?? 0,
    mint: b.mint ?? '',
    owner: b.owner ?? undefined,
    decimals: b.uiTokenAmount?.decimals ?? 0,
  });
  const keys = (list?: Uint8Array[] | null) => (list ?? []).map((k) => bs58.encode(k));
  return {
    signature: bs58.encode(info.signature),
    slot: Number(update.slot),
    accountKeys: [...keys(msg.accountKeys), ...keys(meta.loadedWritableAddresses), ...keys(meta.loadedReadonlyAddresses)],
    instructions: (msg.instructions ?? []).map(grpcIx),
    innerInstructions: (meta.innerInstructions ?? []).map((g) => ({ index: g.index ?? 0, instructions: (g.instructions ?? []).map(grpcIx) })),
    preTokenBalances: (meta.preTokenBalances ?? []).map(bal),
    postTokenBalances: (meta.postTokenBalances ?? []).map(bal),
    failed: meta.err !== null && meta.err !== undefined,
  };
}
