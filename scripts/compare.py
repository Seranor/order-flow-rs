#!/usr/bin/env python3
"""Compare order-flow-rs with order-flow-mcp while both run (stdlib only).

  compare.py OLD_URL NEW_URL [--every SECONDS] [--times N]

Prints the relative difference of each value the orderflow stack stores. The two
servers cut their windows a few milliseconds apart and may lose different trades
when a connection drops, so small differences are normal. Session totals only
compare when both servers started together.
"""
import argparse
import json
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

MARKETS = [(s, m) for s in ("BTC", "ETH") for m in ("perp", "spot")]


def call(url, name, **args):
    body = {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": name, "arguments": args}}
    headers = {"content-type": "application/json", "accept": "application/json, text/event-stream"}
    request = urllib.request.Request(url + "/mcp", json.dumps(body).encode(), headers)
    with urllib.request.urlopen(request, timeout=60) as r:
        return json.loads(json.load(r)["result"]["content"][0]["text"])


def dig(value, path):
    for key in path.split("."):
        value = value.get(key) if isinstance(value, dict) else None
    return value


def row(label, old, new, points=False):
    """Relative difference in %, or in percentage points for values already in %."""
    if isinstance(old, (int, float)) and isinstance(new, (int, float)):
        diff = f"{new - old:+.2f} pt" if points else f"{100 * (new - old) / abs(old):+.3f} %" if old else "-"
    else:
        diff = "same" if old == new else "DIFFERENT"
    print(f"  {label:<34}{old!s:>16}{new!s:>16}{diff:>14}")


def compare(old_url, new_url, pool):
    def both(name, **args):
        jobs = [pool.submit(call, url, name, **args) for url in (old_url, new_url)]
        return [j.result() for j in jobs]

    print(datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"))
    for symbol, market in MARKETS:
        old, new = both("get_market_snapshot", symbol=symbol, market_type=market)
        print(f" {symbol} {market}  (stream age {old['stream_age_s']}s / {new['stream_age_s']}s)")
        for path in ("price.last", "session.vwap", "session.volume", "session.delta"):
            row(path, dig(old, path), dig(new, path))
        for window in ("last_1m", "last_5m", "last_15m"):
            for field in ("volume", "delta", "trades", "covered_s"):
                row(f"{window}.{field}", dig(old, f"flow.{window}.{field}"), dig(new, f"flow.{window}.{field}"))
            row(f"{window}.buy_pct", dig(old, f"flow.{window}.buy_pct"), dig(new, f"flow.{window}.buy_pct"), points=True)
        live = [sorted(c["venue"] for c in s.get("connections", []) if c["status"] == "live") for s in (old, new)]
        row("live venues", len(live[0]), len(live[1]))
        if live[0] != live[1]:
            print("    not live in both:", sorted(set(live[0]) ^ set(live[1])))
    for symbol in ("BTC", "ETH"):
        sides = both("get_derivatives", symbol=symbol)
        okx = [next((v for v in s["venues"] if v["venue"] == "okx-futures"), {}) for s in sides]
        print(f" {symbol} okx-futures")
        for field in ("open_interest", "mark", "funding_pct", "funding_interval_h", "next_funding"):
            row(field, okx[0].get(field), okx[1].get(field))
        old, new = both("get_liquidation_levels", symbol=symbol)
        # Both cache the unfinished bar, so they agree best when they fetched it together.
        print(f" {symbol} liquidation levels  (fetched {old.get('fetched_at')} / {new.get('fetched_at')})")
        for path in ("last", "magnet_above.price", "magnet_above.notional", "magnet_below.price", "magnet_below.notional",
                     "totals.longs_at_risk_usd", "totals.shorts_at_risk_usd"):
            row(path, dig(old, path), dig(new, path))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("old_url")
    parser.add_argument("new_url")
    parser.add_argument("--every", type=float, default=300)
    parser.add_argument("--times", type=int, default=1)
    args = parser.parse_args()
    with ThreadPoolExecutor(2) as pool:
        for i in range(args.times):
            if i:
                time.sleep(args.every)
            compare(args.old_url.rstrip("/"), args.new_url.rstrip("/"), pool)
