#!/usr/bin/env python3
"""Records what the Python gateway answers for random snapshots; the Rust context must match.

  python3 tests/gen_context.py <directory with gateway/ and tags/> > tests/fixtures/context.json

Snapshots have no gaps: with gaps the two differ on purpose (see README.md).
"""
import json
import random
import sys
from datetime import datetime, timezone

root = sys.argv[1]
sys.dont_write_bytecode = True
sys.path[:0] = [root + "/tags", root + "/gateway"]
import gateway  # noqa: E402

SLOT = 1_797_907_800_000
random.seed(7)


def iso(ms):
    return datetime.fromtimestamp(ms / 1000, timezone.utc).isoformat()


def series(market, count):
    price, oi, cvd = random.uniform(1500, 45000), random.uniform(5e8, 2e9), random.uniform(-500, 500)
    lean, trend = random.uniform(0.3, 0.7), random.uniform(-0.002, 0.002)
    for i in reversed(range(count)):
        volume = round(random.uniform(0, 3000), 3) * (random.random() > 0.03)
        delta = round(volume * (2 * min(1, max(0, random.gauss(lean, 0.08))) - 1), 4)
        cvd += delta
        price = round(price * (1 + random.gauss(trend, 0.001)), 2)
        oi *= 1 + random.gauss(0, 0.002 if random.random() > 0.1 else 0.02)
        perp = market == "perp"
        yield [SLOT - i * 300_000, market, price, delta, volume, round(cvd, 3), round(price * 1.001, 2),
               random.choice([300, 300, 120]), 900 + i, oi if perp and random.random() > 0.05 else None,
               round(random.gauss(0, 0.01), 5) if perp else None] + (
                   [round(price * 1.03, 2), 1.5e7, round(price * 0.97, 2), 1.2e7] if perp else [None] * 4)


KEYS = ("slot", "market", "price", "delta15m", "volume15m", "session_cvd", "vwap", "covered_s", "stream_age_s",
        "oi_okx_usd", "funding_pct", "liq_above_price", "liq_above_usd", "liq_below_price", "liq_below_usd")
cases = []
for n in range(60):
    markets = ["perp", "spot"] if n % 10 else [["perp"], ["spot"]][n // 10 % 2]
    count = random.choice([1, 2, 3, 4, 12, 13, 16])
    rows = sorted(r for m in markets for r in series(m, count))
    now = SLOT + random.choice([20_000, 45_000, 299_000, 1_000_000])
    gateway.fetch_snapshots = lambda *_: [{**dict(zip(KEYS, r)), "slot": iso(r[0]), "symbol": "BTC"} for r in rows]
    gateway.datetime = type("Clock", (datetime,), {"now": classmethod(lambda cls, tz=None: datetime.fromtimestamp(now / 1000, tz))})
    context = gateway.build_context("BTC")
    for leg in ("spot", "perp"):
        for key in ("state", "state15"):  # ratings, not part of this server
            (context[leg] or {}).pop(key, None)
    del context["caliber"]
    cases.append({"now": now, "rows": rows, "context": context})
json.dump(cases, sys.stdout, ensure_ascii=False, separators=(",", ":"))
