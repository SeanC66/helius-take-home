# Solana token-transfer index (Helius take-home: reference implementation)

Code behind the design doc. TypeScript + Postgres. Runs on Linux or macOS (on Windows, use WSL: the LaserStream SDK ships no Windows build).

| File | What it is |
|---|---|
| `src/decoder.ts` | Shared transfer decoder + adapters for RPC `getBlock` and Laserstream updates |
| `src/live.ts` | Laserstream consumer (`matchMints`, finalized) with transactional checkpointing and gap hand-off |
| `src/backfill.ts` | Resumable `getBlock` backfill workers over a Postgres work queue |
| `src/rpc.ts` | JSON-RPC client: client-side rate limit, retry with backoff |
| `src/db.ts` | Idempotent bulk insert, tracked mints |
| `sql/schema.sql` | Partitioned table, checkpoints, work queue |
| `src/test-decoder.ts` | Decoder vs. the RPC node's own `jsonParsed` output, plus a regression case |
| `src/test-live.ts` | Feeds real blocks through the live path as Laserstream-shaped messages |
| `measurements/` | Python scripts and results behind the numbers in the doc |

```bash
npm install
export DATABASE_URL=postgres://...  HELIUS_API_KEY=...  RPC_MAX_RPS=4   # your plan's getBlock budget
psql "$DATABASE_URL" -f sql/schema.sql            # partitions are created on demand by both entrypoints
npx tsx src/test-decoder.ts 10                    # decoder check against mainnet
# 1. Live first: on first run it records its starting slot.
LASERSTREAM_ENDPOINT=https://laserstream-mainnet-<region>.helius-rpc.com npx tsx src/live.ts &
# 2. Then backfill the 30 days before that slot (seed ends exactly where live began).
npx tsx src/backfill.ts seed 30 && npx tsx src/backfill.ts work 8
# Failed ranges (after fixing the cause):  npx tsx src/backfill.ts requeue
# Watch:  SELECT * FROM decode_errors;  SELECT * FROM missing_slots;  SELECT status, count(*) FROM backfill_ranges GROUP BY 1;
```

## Testing

Tested against Solana mainnet through Helius, December 2026:

- Decoder vs. the RPC node's own `jsonParsed` parser: 40,879 transfers, 0 mismatches.
- Live path vs. backfill path over the same slots: identical rows (12,726 / 12,726, all columns).
- `getTransfersByAddress` for one wallet in one slot: 117 / 117 transfers matched.

An independent validation pass found failure-handling bugs. All are fixed and re-tested:

| Finding | Fix |
|---|---|
| A listed block returning −32007 was silently treated as empty | Retried, then recorded in `missing_slots` |
| One undecodable update crash-looped the live consumer | Dead-letter table `decode_errors`; the callback never throws |
| One bad slot re-fetched its whole range 5 times | Lanes stop on first failure; permanent errors fail at once |
| Dead workers' ranges retried forever | Bounded by `MAX_ATTEMPTS`, then `failed` |
| Slow workers' ranges processed twice | Heartbeat; ownership-checked status updates |
| One failed flush blocked later flushes and dropped its batch | Chain recovers; batch put back in the buffer |
| `seed` could leave a gap between backfill and live | Live starts first; `seed` ends at live's first slot; `requeue` command |
| A missing partition stopped both paths | Partitions created on demand by both paths |

Not yet tested: the live path against a real LaserStream connection (it needs a Business plan). It was tested by feeding real mainnet blocks through it as LaserStream-shaped messages. Whether `getBlock` can sustain a plan's full RPC rate limit is also untested.
