import json, sys, collections, importlib.util
spec = importlib.util.spec_from_file_location("m", "multi_measure.py")
src = open("multi_measure.py").read().split("pct = lambda")[0]   # reuse rpc/consts only
ns = {}; exec(src, ns)
rpc, MINTS = ns["rpc"], ns["MINTS"]
start, n = int(sys.argv[1]), int(sys.argv[2])
by_prog, by_payer, sigs = collections.Counter(), collections.Counter(), collections.Counter()
tot = 0
slot, done = start, 0
while done < n:
    try:
        b = rpc("getBlock", [slot, {"encoding":"jsonParsed","maxSupportedTransactionVersion":1,"rewards":False}])
    except RuntimeError: slot -= 50; continue
    done += 1
    for tx in b["transactions"]:
        meta = tx["meta"]
        if meta["err"] is not None: continue
        msg = tx["transaction"]["message"]
        keys = [k["pubkey"] for k in msg["accountKeys"]]
        bal = {keys[x["accountIndex"]]: x["mint"] for x in (meta.get("preTokenBalances") or []) + (meta.get("postTokenBalances") or [])}
        top_progs = [ix.get("programId") for ix in msg["instructions"]]
        for inner in meta.get("innerInstructions") or []:
            for ix in inner["instructions"]:
                p = ix.get("parsed")
                if ix.get("program") not in ("spl-token","spl-token-2022") or not isinstance(p, dict): continue
                if p.get("type") not in ("transfer","transferChecked"): continue
                info = p["info"]; mint = info.get("mint") or bal.get(info.get("source")) or bal.get(info.get("destination"))
                if mint not in MINTS or mint in keys: continue
                tot += 1
                by_prog[top_progs[inner["index"]]] += 1
                by_payer[keys[0]] += 1
        # also top-level
        for ix in msg["instructions"]:
            p = ix.get("parsed")
            if ix.get("program") not in ("spl-token","spl-token-2022") or not isinstance(p, dict): continue
            if p.get("type") not in ("transfer","transferChecked"): continue
            info = p["info"]; mint = info.get("mint") or bal.get(info.get("source")) or bal.get(info.get("destination"))
            if mint not in MINTS or mint in keys: continue
            tot += 1; by_prog["(top-level token ix)"] += 1; by_payer[keys[0]] += 1
    slot -= 50
print("mint-absent USDC/USDT transfers:", tot)
print("by calling top-level program:"); [print(f"  {c:5d} {100*c/tot:5.1f}%  {p}") for p, c in by_prog.most_common(6)]
print("by fee payer:"); [print(f"  {c:5d} {100*c/tot:5.1f}%  {p}") for p, c in by_payer.most_common(5)]
print("distinct fee payers:", len(by_payer))
