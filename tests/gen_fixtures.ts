// Runs order-flow-mcp's own engine on fixed input and records its output, which the
// Rust tests must reproduce. Copy this file into an order-flow-mcp checkout (after
// `npm ci`, KuCoin disabled as in production) and run:
//   npx tsx gen_fixtures.ts <order-flow-rs>/tests/fixtures
import { writeFileSync } from "node:fs";
import { liquidationLevelsView } from "./src/liqlevels";
import { LiveMarket } from "./src/market";
import { resolveMarket } from "./src/resolve";
import { snapshotView } from "./src/views";

const out = process.argv[2];
let seed = 42;
const rnd = () => (seed = (seed * 1103515245 + 12345) % 2147483648) / 2147483648;
const START = 1_797_900_000_000;

// ─── flow: 20 minutes of trades with late prints, quiet venues and a 200 s gap ───
const spec = resolveMarket("BTC", "all", "perp");
const trades: [string, number, number, number, string][] = [];
let time = START, price = 45_568.8;
for (let i = 0; i < 1300; i++) {
  time += Math.floor(rnd() * 1800) + (i === 600 ? 200_000 : 0);
  price = Math.round((price + (rnd() - 0.5) * 12) * 10) / 10;
  const late = rnd() < 0.08 ? Math.floor(rnd() * 4000) : 0;
  // The last venue stops printing early, so it must drop out of the reference price.
  const venues = i > 1100 ? spec.venues.slice(0, -1) : spec.venues;
  trades.push([venues[Math.floor(rnd() * venues.length)], time - late, price, Math.round(rnd() ** 4 * 50_000) / 10_000 + 0.0001, rnd() < 0.54 ? "buy" : "sell"]);
}
const now = time + 700;
Date.now = () => now;
const market = new LiveMarket(spec, false);
const manager = market.manager as unknown as { onTrade(t: unknown): void; flushNow(): void };
for (const [venue, timestamp, p, quantity, side] of trades) {
  manager.onTrade({ id: "", venue, symbol: spec.symbol, timestamp, localTimestamp: now, price: p, quantity, quoteVolume: p * quantity, side, marketType: "perpetual" });
}
manager.flushNow();
const snapshot = snapshotView(market);
writeFileSync(`${out}/flow.json`, JSON.stringify({ now, trades, flow: snapshot.flow, session: snapshot.session, price: snapshot.price, tick_size: snapshot.tick_size }));

// ─── liquidation levels: 145 synthetic 5m bars, one open-interest sample missing ───
const klines: unknown[][] = [], oi: unknown[] = [];
let close = 45_500, interest = 116_000;
for (let i = 0; i < 145; i++) {
  const open = close;
  close = Math.round((open + (rnd() - 0.5) * 160) * 10) / 10;
  const high = Math.max(open, close) + Math.round(rnd() * 400) / 10, low = Math.min(open, close) - Math.round(rnd() * 400) / 10;
  const volume = Math.round(rnd() * 900_000) / 1000;
  interest = Math.round((interest + (rnd() - 0.48) * 700) * 1000) / 1000;
  const t = START + i * 300_000;
  klines.push([t, `${open}`, `${high}`, `${low}`, `${close}`, `${volume}`, t + 299_999, "0", 1, `${volume * rnd()}`, "0", "0"]);
  if (i !== 70) oi.push({ symbol: "BTCUSDT", sumOpenInterest: `${interest}`, timestamp: t + 300_000 });
}
globalThis.fetch = (async (url: string) => new Response(JSON.stringify(url.includes("klines") ? klines : oi))) as typeof fetch;
const { fetched_at: _f, next_refresh: _n, ...liquidation } = await liquidationLevelsView("BTCUSDT", "12h", 5, 12);
writeFileSync(`${out}/liquidation.json`, JSON.stringify({ klines, oi, view: liquidation }));
process.exit(0);
