import json, time, threading, urllib.request, urllib.error, statistics, sys
URL="https://mainnet.helius-rpc.com/"
def call(method, params):
    req=urllib.request.Request(URL,data=json.dumps({"jsonrpc":"2.0","id":1,"method":method,"params":params}).encode(),headers={"Content-Type":"application/json"})
    t=time.time()
    try:
        body=urllib.request.urlopen(req,timeout=60).read(); return 200, time.time()-t, len(body)
    except urllib.error.HTTPError as e: return e.code, time.time()-t, 0
tip=json.loads(urllib.request.urlopen(urllib.request.Request(URL,data=b'{"jsonrpc":"2.0","id":1,"method":"getSlot","params":[{"commitment":"finalized"}]}',headers={"Content-Type":"application/json"})).read())["result"]
slot=[tip-5000]
lock=threading.Lock()
for rps in [float(x) for x in sys.argv[1:]]:
    res=[]; threads=[]; dur=20; t0=time.time(); i=0
    while time.time()-t0<dur:
        with lock: slot[0]-=1; s=slot[0]
        th=threading.Thread(target=lambda s=s: res.append(call("getBlock",[s,{"encoding":"json","maxSupportedTransactionVersion":1,"rewards":False}])))
        th.start(); threads.append(th); i+=1
        time.sleep(max(0, t0+i/rps-time.time()))
    for th in threads: th.join()
    ok=[r for r in res if r[0]==200]; lim=sum(r[0]==429 for r in res)
    print(f"{rps:5.1f} req/s: {len(res)} sent, {len(ok)} ok, {lim} x429, other {len(res)-len(ok)-lim}; "
          f"latency p50 {statistics.median([r[1] for r in ok]) if ok else 0:.2f}s, avg block {statistics.mean([r[2] for r in ok])/1e6 if ok else 0:.1f} MB", flush=True)
    time.sleep(15)
