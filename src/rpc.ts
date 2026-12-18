/** Minimal JSON-RPC client with rate limiting and retry: enough for getBlocks/getBlock backfill. */

const RPC_URL = process.env.HELIUS_RPC_URL ?? `https://mainnet.helius-rpc.com/?api-key=${process.env.HELIUS_API_KEY ?? ''}`;

// Solana RPC error codes for "no block returned". Neither is retried here; the caller decides.
// -32007 means "skipped, or missing due to ledger jump", so it is only benign for a slot that
// getBlocks did NOT list. -32009 means the block isn't in long-term storage.
export const SLOT_SKIPPED = -32007;
export const SLOT_MISSING_IN_STORAGE = -32009;

// Node-side conditions that clear up on their own: block not available yet, node behind,
// status not available, minimum context slot not reached. Every other JSON-RPC error is
// deterministic (bad params, unsupported version, ...) and retrying it only wastes credits.
const TRANSIENT_RPC_CODES = new Set([-32004, -32005, -32014, -32016]);

export class RpcError extends Error {
  constructor(readonly code: number, message: string) {
    super(message);
  }
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/**
 * Client-side rate limit (requests/second for this process). Staying under the plan's limit is
 * much faster than hitting it: every 429 costs a backoff. Split the plan's budget across processes.
 */
const MAX_RPS = Number(process.env.RPC_MAX_RPS ?? 4);
if (!Number.isFinite(MAX_RPS) || MAX_RPS <= 0) throw new Error(`RPC_MAX_RPS must be a positive number, got ${process.env.RPC_MAX_RPS}`);
let nextSlotAt = 0;
async function throttle() {
  const now = Date.now();
  const at = Math.max(now, nextSlotAt);
  nextSlotAt = at + 1000 / MAX_RPS;
  if (at > now) await sleep(at - now);
}

export async function rpc<T>(method: string, params: unknown[], maxAttempts = 6): Promise<T> {
  for (let attempt = 1; ; attempt++) {
    let retryable: string;
    let retryAfterMs = 0;
    await throttle();
    try {
      const res = await fetch(RPC_URL, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ jsonrpc: '2.0', id: 1, method, params }),
        signal: AbortSignal.timeout(60_000),
      });
      if (res.status === 429 || res.status >= 500) {
        retryable = `HTTP ${res.status}`;
        retryAfterMs = Number(res.headers.get('retry-after') ?? 0) * 1000 || 0;
        await res.body?.cancel(); // release the connection
      } else if (!res.ok) {
        throw new RpcError(res.status, `${method}: HTTP ${res.status} ${await res.text()}`);
      } else {
        const body = (await res.json()) as { result?: T; error?: { code: number; message: string } };
        if (!body.error) return body.result as T;
        if (!TRANSIENT_RPC_CODES.has(body.error.code) || attempt >= maxAttempts) {
          throw new RpcError(body.error.code, `${method}: ${body.error.message}`);
        }
        retryable = `RPC ${body.error.code}`;
      }
    } catch (e) {
      if (e instanceof RpcError) throw e;
      retryable = (e as Error).name; // network error / timeout
    }
    if (attempt >= maxAttempts) throw new Error(`${method}: gave up after ${attempt} attempts (${retryable})`);
    // Exponential backoff with jitter, capped at 30s; never sooner than the server's Retry-After.
    await sleep(Math.max(retryAfterMs, Math.min(30_000, 500 * 2 ** attempt) * (0.5 + Math.random())));
  }
}

export interface RpcBlock<Tx> {
  blockTime: number | null;
  transactions: Tx[];
}

export function getBlock<Tx>(slot: number, encoding: 'json' | 'jsonParsed' = 'json') {
  return rpc<RpcBlock<Tx>>('getBlock', [
    slot,
    {
      encoding,
      commitment: 'finalized',
      transactionDetails: 'full',
      rewards: false,
      // Mainnet carries v1 (SIMD-0385) transactions; with 0 the whole block request fails.
      maxSupportedTransactionVersion: 1,
    },
  ]);
}
