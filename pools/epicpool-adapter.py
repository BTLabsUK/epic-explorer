#!/usr/bin/env python3
"""Serves pool APIs that epic-feed cannot read directly in the shape it reads for a
pool (the IniAku /api/pool/stats layout), one route per pool:

  /api/pool/stats            epicpool.io  (/api/v1/pool/summary, /pool/stats)
  /minefleet/api/pool/stats  MineFleet    (/api/pools, /api/pools/<id>/blocks)

Upstream calls have a timeout and a cache per pool; on failure the last good
answer is served, up to 1 h old, then 503. One pool failing never touches another.

Setting: ADAPTER_LISTEN (127.0.0.1:8081)."""
import json, os, threading, time, urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

TTL, STALE_MAX, TIMEOUT = 60, 3600, 6
UA = {"User-Agent": "epic-explorer-pool-adapter/2"}

def get(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=TIMEOUT) as r:
        return json.loads(r.read(4 << 20))

def wrap(info, stats, last):
    return {"status": True, "data": {"poolInfo": info, "poolStats": stats,
                                      "poolBlocks": {"lastFound": last, "latest": []}}}

def epicpool():
    base = "https://epicpool.io/api/v1"
    s, st = get(base + "/pool/summary"), get(base + "/pool/stats")
    a = s["algos"]
    lasts = [x["last_block"]["height"] for x in a.values() if x.get("last_block")]
    return wrap(
        {"method": [s.get("payout_scheme", "PPLNS").lower()], "fee": str(s.get("fee_percent")),
         "threshold": s.get("payout_threshold")},
        {"activeUsers": st.get("users_active", 0), "activeWorkers": st.get("workers_active", 0),
         "hashrateRandomX": a["randomx"]["hashrate"], "hashrateProgPow": a["progpow"]["hashrate"],
         "hashrateCuckoo": a["cuckoo"]["hashrate"],
         "onlineRandomX": a["randomx"]["miners"], "onlineProgPow": a["progpow"]["miners"],
         "onlineCuckoo": a["cuckoo"]["miners"], "currentHeight": s.get("height")},
        max(lasts) if lasts else 0)

def minefleet():
    """Miningcore API, one pool per algorithm: epic-pplns (ProgPoW), epic-cpu-pplns (RandomX)."""
    base = "https://pool.minefleet.fr/api"
    by = {}
    for p in get(base + "/pools")["pools"]:
        if (p.get("coin") or {}).get("symbol") == "EPIC":
            by[str(p["coin"].get("algorithm", "")).lower()] = p
    if not by:
        raise ValueError("no EPIC pool in /api/pools")
    stat = lambda alg, k: (by.get(alg) or {}).get("poolStats", {}).get(k) or 0
    last = 0
    for p in by.values():
        try:   # the last block is extra: without it the figures still count
            for b in get(f"{base}/pools/{p['id']}/blocks?page=0&pageSize=5"):
                if b.get("status") != "orphaned":
                    last = max(last, int(b.get("blockHeight") or 0))
        except Exception:
            pass
    any_p = next(iter(by.values()))
    return wrap(
        {"method": [str(any_p.get("paymentProcessing", {}).get("payoutScheme", "PPLNS")).lower()],
         "fee": str(max(float(p.get("poolFeePercent") or 0) for p in by.values())),
         "threshold": any_p.get("paymentProcessing", {}).get("minimumPayment")},
        {"activeUsers": sum(stat(a, "connectedMiners") for a in by),
         "activeWorkers": sum(stat(a, "connectedWorkers") for a in by),
         "hashrateRandomX": stat("randomx", "poolHashrate"), "hashrateProgPow": stat("progpow", "poolHashrate"),
         "hashrateCuckoo": stat("cuckoo", "poolHashrate"),
         "onlineRandomX": stat("randomx", "connectedMiners"), "onlineProgPow": stat("progpow", "connectedMiners"),
         "onlineCuckoo": stat("cuckoo", "connectedMiners"),
         "currentHeight": any_p.get("networkStats", {}).get("blockHeight")},
        last)

class Pool:
    def __init__(self, build):
        self.build, self.lock, self.t, self.body = build, threading.Lock(), 0, None

    def current(self):
        with self.lock:
            age = time.time() - self.t
            if self.body is not None and age < TTL:
                return self.body
            try:
                self.body, self.t = json.dumps(self.build()).encode(), time.time()
            except Exception:
                if self.body is None or age > STALE_MAX:
                    self.body = None
                    return None
                self.t = time.time() - TTL + 15   # retry upstream in 15 s
            return self.body

ROUTES = {"/api/pool/stats": Pool(epicpool), "/minefleet/api/pool/stats": Pool(minefleet)}

class H(BaseHTTPRequestHandler):
    def do_GET(self):
        pool = ROUTES.get(self.path.split("?")[0])
        if pool is None:
            self.send_response(404); self.end_headers(); return
        b = pool.current()
        self.send_response(200 if b else 503)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(b or b'{"status":false}')
    def log_message(self, *a): pass

if __name__ == "__main__":
    host, port = os.environ.get("ADAPTER_LISTEN", "127.0.0.1:8081").rsplit(":", 1)
    ThreadingHTTPServer((host, int(port)), H).serve_forever()
