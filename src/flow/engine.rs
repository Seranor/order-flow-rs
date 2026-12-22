//! Trade aggregation for one market: 1-second flow bars, session totals and the
//! median reference price. Pure state, no I/O. Same rules as order-flow-mcp.

use super::venue::Venue;
use crate::num::{fixed, json, pct, sig, usd};
use serde_json::{Value, json};
use std::collections::VecDeque;

const BAR_MS: i64 = 1000;
/// Two hours of 1-second bars.
const MAX_BARS: usize = 7200;
const MAX_GAP_FILL: i64 = 120;
/// Venues silent for longer than this do not count towards the reference price.
const PRINT_MAX_AGE_MS: i64 = 60_000;
const SECONDS_PER_YEAR: f64 = 365.0 * 86_400.0;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Trade {
    pub time: i64,
    pub price: f64,
    /// Base units.
    pub qty: f64,
    pub buy: bool,
}

#[derive(Clone, Copy)]
struct Bar {
    time: i64,
    open: f64,
    high: f64,
    low: f64,
    close: f64,
    volume: f64,
    buy: f64,
    sell: f64,
    trades: u64,
}

impl Bar {
    fn empty(time: i64, price: f64) -> Self {
        Bar {
            time,
            open: price,
            high: price,
            low: price,
            close: price,
            volume: 0.0,
            buy: 0.0,
            sell: 0.0,
            trades: 0,
        }
    }
}

#[derive(Default)]
struct Session {
    open: f64,
    high: f64,
    low: f64,
    volume: f64,
    notional: f64,
    buy: f64,
    sell: f64,
    trades: u64,
    max_trade: f64,
    sum_p2q: f64,
}

impl Session {
    fn vwap(&self) -> f64 {
        self.notional / self.volume
    }
    fn vwap_std(&self) -> f64 {
        (self.sum_p2q / self.volume - self.vwap().powi(2))
            .max(0.0)
            .sqrt()
    }
}

struct Print {
    venue: Venue,
    time: i64,
    price: f64,
}

pub struct Reference {
    price: f64,
    print: f64,
    print_venue: Venue,
    venues: usize,
}

#[derive(Default)]
pub struct Engine {
    bars: VecDeque<Bar>,
    live: Option<Bar>,
    session: Option<Session>,
    /// Each venue's latest print, newest arrival first.
    prints: Vec<Print>,
    tick: Option<f64>,
}

impl Engine {
    pub fn has_trades(&self) -> bool {
        self.session.is_some()
    }

    pub fn on_trade(&mut self, venue: Venue, t: Trade) {
        self.tick.get_or_insert_with(|| tick_size(t.price));
        self.prints.retain(|p| p.venue != venue);
        self.prints.insert(
            0,
            Print {
                venue,
                time: t.time,
                price: t.price,
            },
        );

        let s = self.session.get_or_insert_with(|| Session {
            open: t.price,
            high: t.price,
            low: t.price,
            ..Default::default()
        });
        s.high = s.high.max(t.price);
        s.low = s.low.min(t.price);
        s.volume += t.qty;
        s.notional += t.price * t.qty;
        s.sum_p2q += t.price * t.price * t.qty;
        *(if t.buy { &mut s.buy } else { &mut s.sell }) += t.qty;
        s.trades += 1;
        s.max_trade = s.max_trade.max(t.qty);

        let bar = self.bar_for(t);
        bar.high = bar.high.max(t.price);
        bar.low = bar.low.min(t.price);
        bar.close = t.price;
        bar.volume += t.qty;
        *(if t.buy { &mut bar.buy } else { &mut bar.sell }) += t.qty;
        bar.trades += 1;
    }

    /// The live bar, after closing it and filling empty seconds when `t` starts a new
    /// one. A late print from a slower venue folds into the current bar.
    fn bar_for(&mut self, t: Trade) -> &mut Bar {
        let bucket = t.time.div_euclid(BAR_MS) * BAR_MS;
        if let Some(prev) = self.live.filter(|b| bucket > b.time) {
            self.bars.push_back(prev);
            let missing = ((bucket - prev.time) / BAR_MS - 1).min(MAX_GAP_FILL);
            self.bars
                .extend((1..=missing).map(|i| Bar::empty(prev.time + i * BAR_MS, prev.close)));
            self.bars.drain(..self.bars.len().saturating_sub(MAX_BARS));
            self.live = None;
        }
        self.live.get_or_insert_with(|| Bar::empty(bucket, t.price))
    }

    /// Median of each venue's latest print. Venues quote in USDT, USDC or USD a few bps
    /// apart, so the newest print alone jumps between those levels.
    pub fn reference(&self) -> Option<Reference> {
        let newest = self.prints.first()?;
        let recent = self
            .prints
            .iter()
            .take_while(|p| p.time >= newest.time - PRINT_MAX_AGE_MS);
        let mut prices: Vec<f64> = recent.map(|p| p.price).collect();
        prices.sort_by(f64::total_cmp);
        let mid = prices.len() / 2;
        let price = if prices.len() % 2 == 1 {
            prices[mid]
        } else {
            (prices[mid - 1] + prices[mid]) / 2.0
        };
        Some(Reference {
            price,
            print: newest.price,
            print_venue: newest.venue,
            venues: prices.len(),
        })
    }

    pub fn tick(&self) -> f64 {
        self.tick.unwrap_or(10.0)
    }

    /// A price rounded with enough decimals for the instrument.
    pub fn price(&self, x: impl Into<Option<f64>>) -> Value {
        json(
            x.into()
                .and_then(|x| fixed(x, (tick_decimals(self.tick()) + 1).min(10))),
        )
    }

    pub fn price_json(&self) -> Value {
        let r = self.reference();
        let r = r.as_ref();
        json!({
            "last": self.price(r.map(|r| r.price)),
            "last_note": r.map(|r| format!("median of {} venues' latest prints", r.venues)),
            "last_print": self.price(r.map(|r| r.print)),
            "last_print_venue": r.map(|r| r.print_venue.id()),
            "mid": null, "spread_bps": null, "best_bid": null, "best_ask": null,
        })
    }

    pub fn session_json(&self) -> Value {
        let Some(s) = &self.session else {
            return Value::Null;
        };
        let last = self.reference().map_or(s.open, |r| r.price);
        let sigma = (s.vwap_std() > 0.0).then(|| (last - s.vwap()) / s.vwap_std());
        json!({
            "open": self.price(s.open),
            "high": self.price(s.high),
            "low": self.price(s.low),
            "change_pct": json(pct((last - s.open) / s.open, 3)),
            "vwap": self.price(s.vwap()),
            "vwap_std": self.price(s.vwap_std()),
            "sigma_from_vwap": json(sigma.and_then(|x| fixed(x, 2))),
            "volume": json(sig(s.volume, 5)),
            "notional_usd": usd(s.notional),
            "buy_volume": json(sig(s.buy, 5)),
            "sell_volume": json(sig(s.sell, 5)),
            "delta": json(sig(s.buy - s.sell, 5)),
            "buy_pct": json(fixed(s.buy / s.volume * 100.0, 1)),
            "trades": s.trades,
            "avg_trade": json(sig(s.volume / s.trades as f64, 5)),
            "max_trade": json(sig(s.max_trade, 5)),
        })
    }

    pub fn flow_json(&self, now: i64) -> Value {
        json!({
            "last_1m": self.window(now, 60_000),
            "last_5m": self.window(now, 300_000),
            "last_15m": self.window(now, 900_000),
            "volume_z_1m": json(self.volume_z(60, 20).and_then(|z| fixed(z, 2))),
            "realized_vol_5m_ann_pct": json(self.realized_vol(5, 60).and_then(|v| fixed(v, 1))),
        })
    }

    fn window(&self, now: i64, window_ms: i64) -> Value {
        let mut newest_first = self
            .live
            .iter()
            .chain(self.bars.iter().rev())
            .take_while(|b| b.time >= now - window_ms);
        let Some(last) = newest_first.next() else {
            return Value::Null;
        };
        let (mut first, mut notional) = (last, 0.0);
        let mut sum = Bar {
            high: f64::NEG_INFINITY,
            low: f64::INFINITY,
            ..Bar::empty(0, 0.0)
        };
        for b in std::iter::once(last).chain(newest_first) {
            first = b;
            sum.volume += b.volume;
            sum.buy += b.buy;
            sum.sell += b.sell;
            sum.trades += b.trades;
            notional += b.volume * b.close;
            if b.trades > 0 {
                sum.high = sum.high.max(b.high);
                sum.low = sum.low.min(b.low);
            }
        }
        let covered_ms = window_ms.min(last.time - first.time + BAR_MS);
        json!({
            "covered_s": covered_ms / 1000,
            "volume": json(sig(sum.volume, 5)),
            "notional_usd": usd(notional),
            "buy_volume": json(sig(sum.buy, 5)),
            "sell_volume": json(sig(sum.sell, 5)),
            "delta": json(sig(sum.buy - sum.sell, 5)),
            "buy_pct": json(fixed(sum.buy / sum.volume * 100.0, 1)),
            "trades": sum.trades,
            "price_change_pct": json(pct((last.close - first.open) / first.open, 3)),
            "high": json(sum.high),
            "low": json(sum.low),
        })
    }

    /// Completed bars merged into `seconds`-long ones: (volume, close).
    fn resample(&self, seconds: i64) -> Vec<(f64, f64)> {
        let mut out: Vec<(f64, f64)> = Vec::new();
        let mut current = None;
        for b in &self.bars {
            let bucket = b.time.div_euclid(seconds * 1000);
            match out.last_mut().filter(|_| current == Some(bucket)) {
                Some(bar) => *bar = (bar.0 + b.volume, b.close),
                None => out.push((b.volume, b.close)),
            }
            current = Some(bucket);
        }
        out
    }

    /// Volume z-score of the latest bar against the `window` bars before it.
    fn volume_z(&self, seconds: i64, window: usize) -> Option<f64> {
        let bars = self.resample(seconds);
        let (latest, before) = bars.split_last()?;
        let base = &before[before.len().saturating_sub(window)..];
        if base.len() < window.min(10) {
            return None;
        }
        let n = base.len() as f64;
        let mean = base.iter().map(|b| b.0).sum::<f64>() / n;
        let std = (base.iter().map(|b| (b.0 - mean).powi(2)).sum::<f64>() / (n - 1.0)).sqrt();
        Some(if std > 0.0 {
            (latest.0 - mean) / std
        } else {
            0.0
        })
    }

    /// Annualized close-to-close volatility (%) over the last `window` bars.
    fn realized_vol(&self, seconds: i64, window: usize) -> Option<f64> {
        let bars = self.resample(seconds);
        if bars.len() < 12 {
            return None;
        }
        let tail = &bars[bars.len().saturating_sub(window + 1)..];
        let sum: f64 = tail
            .windows(2)
            .map(|w| (w[1].1 / w[0].1).ln().powi(2))
            .sum();
        let mean = sum / (tail.len() - 1) as f64;
        Some((mean * SECONDS_PER_YEAR / seconds as f64).sqrt() * 100.0)
    }
}

/// About 1 bp of price, rounded up to a 1 / 2 / 2.5 / 5 × 10ⁿ step.
fn tick_size(price: f64) -> f64 {
    let raw = price * 0.0001;
    let magnitude = 10f64.powi(raw.log10().floor() as i32);
    let step = [1.0, 2.0, 2.5, 5.0]
        .into_iter()
        .find(|s| raw / magnitude <= *s)
        .unwrap_or(10.0);
    sig(step * magnitude, 6).unwrap_or(1.0)
}

/// Fewest decimals that represent the tick exactly (0.25 → 2).
fn tick_decimals(tick: f64) -> i32 {
    let exact = |d: &i32| {
        let scaled = tick * 10f64.powi(*d);
        (scaled - scaled.round()).abs() < 1e-9 * scaled.max(1.0)
    };
    (0..10).find(exact).unwrap_or(10)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Trades replayed through order-flow-mcp itself (tests/gen_fixtures.ts) must give the same output.
    #[test]
    fn matches_order_flow_mcp() {
        let f: Value =
            serde_json::from_str(include_str!("../../tests/fixtures/flow.json")).unwrap();
        let mut engine = Engine::default();
        for t in f["trades"].as_array().unwrap() {
            let venue = Venue::PERP.into_iter().find(|v| t[0] == v.id()).unwrap();
            let num = |i: usize| t[i].as_f64().unwrap();
            engine.on_trade(
                venue,
                Trade {
                    time: num(1) as i64,
                    price: num(2),
                    qty: num(3),
                    buy: t[4] == "buy",
                },
            );
        }
        let now = f["now"].as_i64().unwrap();
        assert_eq!(engine.flow_json(now), f["flow"]);
        assert_eq!(engine.session_json(), f["session"]);
        assert_eq!(engine.price_json(), f["price"]);
        assert_eq!(json(engine.tick()), f["tick_size"]);
    }

    #[test]
    fn tick_sizes() {
        assert_eq!(
            (tick_size(45_568.8), tick_size(3_012.4), tick_size(88_000.0)),
            (5.0, 0.5, 10.0)
        );
        assert_eq!(
            (tick_decimals(5.0), tick_decimals(0.5), tick_decimals(0.25)),
            (0, 1, 2)
        );
    }
}
