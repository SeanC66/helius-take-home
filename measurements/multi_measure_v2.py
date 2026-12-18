"""Classify SPL token transfers for selected mints across several mainnet windows."""
import json, sys, time, collections, urllib.request, urllib.error
RPC = "https://mainnet.helius-rpc.com/"
MINTS = {
    "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v": "USDC",
    "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB": "USDT",
    "6p6xgHyF7AeE6TZkSmFsko444wqoP15icUSqi2jfGiPN": "TRUMP",
    "2zMMhcVQEXDtdE6vsFS7S7D5oUodfJHE8vd1gnBouauv": "PENGU",
}
TOKEN_PROGS = {"spl-token", "spl-token-2022"}
RL = collections.Counter()

def rpc(method, params, tries=8):
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode()
    for i in range(tries):
        try:
            req = urllib.request.Request(RPC, data=body, headers={"Content-Type": "application/json"})
            r = json.load(urllib.request.urlopen(req, timeout=60))
            if "error" in r: raise RuntimeError(r["error"])
            return r["result"]
        except urllib.error.HTTPError as e:
            if e.code not in (429, 502, 503): raise
            RL[e.code] += 1; time.sleep(2 ** i)
    raise RuntimeError("gave up after retries")

def measure(start_slot, n_blocks, step, stats):
    slot, done = start_slot, 0
    while done < n_blocks:
        try:
            b = rpc("getBlock", [slot, {"encoding": "jsonParsed", "maxSupportedTransactionVersion": 1,
                                        "transactionDetails": "full", "rewards": False}])
        except RuntimeError as e:
            err = e.args[0]
            if isinstance(err, dict) and err.get("code") in (-32007, -32009):
                stats["_"]["skipped_slots"] += 1; slot -= step; continue
            raise
        done += 1
        for tx in b["transactions"]:
            meta = tx["meta"]
            stats["_"]["txs"] += 1
            if meta["err"] is not None:
                stats["_"]["failed_txs"] += 1; continue
            keys = [k["pubkey"] for k in tx["transaction"]["message"]["accountKeys"]]  # includes ALT-loaded
            keyset = set(keys)
            bal_mint = {keys[x["accountIndex"]]: x["mint"]
                        for x in (meta.get("preTokenBalances") or []) + (meta.get("postTokenBalances") or [])}
            ixs = [(ix, False) for ix in tx["transaction"]["message"]["instructions"]]
            for inner in meta.get("innerInstructions") or []:
                ixs += [(ix, True) for ix in inner["instructions"]]
            for ix, is_inner in ixs:
                if ix.get("program") not in TOKEN_PROGS: continue
                p = ix.get("parsed")
                if not isinstance(p, dict): continue
                t, info = p.get("type"), p.get("info", {})
                if t not in ("transfer", "transferChecked", "transferCheckedWithFee"): continue
                mint = info.get("mint") or bal_mint.get(info.get("source")) or bal_mint.get(info.get("destination"))
                stats["_"]["all_transfers"] += 1
                if mint is None: stats["_"]["unresolved_mint"] += 1
                name = MINTS.get(mint)
                if not name: continue
                s = stats[name]
                s["transfers"] += 1
                s["plain"] += t == "transfer"
                s["inner"] += is_inner
                s["mint_absent_from_tx"] += mint not in keyset
        slot -= step
        time.sleep(0.3)

pct = lambda a, b: f"{100*a/b:5.1f}%" if b else "  n/a"
tip = rpc("getSlot", [{"commitment": "finalized"}])
# windows: now, ~1h, ~6h, ~24h ago (~400ms slots => 9000 slots/h)
windows = [("now", tip), ("-1h", tip - 9000), ("-6h", tip - 54000), ("-24h", tip - 216000)]
n_blocks = int(sys.argv[1]) if len(sys.argv) > 1 else 50
total = collections.defaultdict(collections.Counter)
rows = []
for label, start in windows:
    stats = collections.defaultdict(collections.Counter)
    measure(start, n_blocks, 50, stats)
    for k, v in stats.items(): total[k].update(v)
    rows.append((label, start, stats))

def report(label, stats):
    g = stats["_"]
    print(f"\n== {label}: txs={g['txs']} failed={pct(g['failed_txs'], g['txs'])} "
          f"token_transfers={g['all_transfers']} unresolved_mint={g['unresolved_mint']} skipped_slots={g['skipped_slots']}")
    print(f"   {'token':5} {'n':>6} {'plain':>7} {'inner':>7} {'mint-absent':>12}")
    for name in MINTS.values():
        s = stats[name]
        print(f"   {name:5} {s['transfers']:6d} {pct(s['plain'], s['transfers']):>7} "
              f"{pct(s['inner'], s['transfers']):>7} {pct(s['mint_absent_from_tx'], s['transfers']):>8} ({s['mint_absent_from_tx']})")

for label, start, stats in rows: report(f"window {label} (from slot {start}, {n_blocks} blocks, every 50 slots)", stats)
report("ALL WINDOWS", total)
print("\nretries:", dict(RL))
json.dump({k: dict(v) for k, v in total.items()}, open("multi_measure_result_v2.json", "w"), indent=1)
