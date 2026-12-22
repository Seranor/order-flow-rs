//! Estimated liquidation levels, the way public liquidation heatmaps do it: when open
//! interest rises during a bar, new positions opened near its typical price, split
//! long/short by taker buy share and spread over common leverage tiers. A level stays
//! until price trades through it and shrinks when open interest falls.
//! Input is Binance klines and open-interest history. An estimate, not exchange data.

use crate::num::{fixed, iso, json as number, now_ms, round, sig, usd};
use serde_json::{Value, json};
use std::collections::HashMap;
use tokio::sync::Mutex;

const FAPI: &str = "https://fapi.binance.com";
const BINS: usize = 200;
const GRID_ROWS: usize = 20;
/// (leverage, share of new positions)
const TIERS: [(f64, f64); 4] = [(10.0, 0.25), (25.0, 0.3), (50.0, 0.25), (100.0, 0.2)];
const MAINTENANCE_MARGIN: f64 = 0.004;
/// Binance publishes open interest a little after the bar closes.
const PUBLISH_DELAY_MS: i64 = 20_000;

struct Window {
    name: &'static str,
    period: &'static str,
    period_ms: i64,
    bars: usize,
}

const WINDOWS: [Window; 4] = [
    Window {
        name: "12h",
        period: "5m",
        period_ms: 300_000,
        bars: 144,
    },
    Window {
        name: "24h",
        period: "5m",
        period_ms: 300_000,
        bars: 288,
    },
    Window {
        name: "3d",
        period: "15m",
        period_ms: 900_000,
        bars: 288,
    },
    Window {
        name: "7d",
        period: "1h",
        period_ms: 3_600_000,
        bars: 168,
    },
];

struct Bar {
    time: i64,
    high: f64,
    low: f64,
    close: f64,
    volume: f64,
    buy_volume: f64,
    /// Base units at the bar's close.
    open_interest: f64,
}

struct History {
    bars: Vec<Bar>,
    fetched: i64,
    expires: i64,
}

/// Fetches Binance history and caches it until the next bar closes.
pub struct Levels {
    http: reqwest::Client,
    cache: Mutex<HashMap<(String, &'static str), History>>,
}

impl Levels {
    pub fn new(http: reqwest::Client) -> Self {
        Levels {
            http,
            cache: Mutex::default(),
        }
    }

    pub async fn view(
        &self,
        symbol: &str,
        window: &str,
        levels: usize,
        columns: usize,
    ) -> Result<Value, String> {
        let window = WINDOWS
            .iter()
            .find(|w| w.name == window)
            .ok_or("window must be 12h, 24h, 3d or 7d")?;
        // Held while fetching, so simultaneous requests share one download.
        let mut cache = self.cache.lock().await;
        let key = (symbol.to_string(), window.name);
        if cache.get(&key).is_none_or(|h| now_ms() >= h.expires) {
            cache.remove(&key);
            let history = self.fetch(symbol, window).await?;
            cache.insert(key.clone(), history);
        }
        let history = &cache[&key];
        let mut out = view(symbol, window, &history.bars, levels, columns)?;
        out["fetched_at"] = json!(iso(history.fetched));
        out["next_refresh"] = json!(iso(history.expires));
        Ok(out)
    }

    async fn fetch(&self, symbol: &str, window: &Window) -> Result<History, String> {
        // One extra bar, so the first column already has an open-interest change.
        let (period, limit) = (window.period, window.bars + 1);
        let (klines, interest) = tokio::try_join!(
            self.get(format!(
                "/fapi/v1/klines?symbol={symbol}&interval={period}&limit={limit}"
            )),
            self.get(format!(
                "/futures/data/openInterestHist?symbol={symbol}&period={period}&limit={limit}"
            )),
        )?;
        let now = now_ms();
        let expires = (now + window.period_ms - 1).div_euclid(window.period_ms) * window.period_ms
            + PUBLISH_DELAY_MS;
        Ok(History {
            bars: read_bars(&klines, &interest, window.period_ms)?,
            fetched: now,
            expires,
        })
    }

    async fn get(&self, path: String) -> Result<Value, String> {
        let send = || self.http.get(format!("{FAPI}{path}")).send();
        // One retry: a dropped connection would otherwise cost a whole five-minute snapshot.
        let response = match send().await {
            Err(_) => send().await,
            sent => sent,
        };
        let response = response.map_err(|e| format!("Binance request failed: {e}"))?;
        match response.status().as_u16() {
            200 => response
                .json()
                .await
                .map_err(|e| format!("Unexpected Binance response: {e}")),
            code @ (403 | 451) => Err(format!(
                "Binance futures REST refused this server's location (HTTP {code}); estimated liquidation levels need fapi.binance.com."
            )),
            code => Err(format!(
                "Binance request failed ({code}): {}",
                path.split('?').next().unwrap_or_default()
            )),
        }
    }
}

/// An open-interest sample stamped at a bar's end belongs to that bar; bars without
/// one keep the previous value.
fn read_bars(klines: &Value, interest: &Value, period_ms: i64) -> Result<Vec<Bar>, String> {
    let (Some(klines), Some(interest)) = (klines.as_array(), interest.as_array()) else {
        return Err("Unexpected Binance response".into());
    };
    let num = |v: &Value| {
        v.as_f64()
            .or_else(|| v.as_str()?.parse().ok())
            .filter(|x: &f64| x.is_finite())
    };
    let sample = |s: &Value| {
        Some((
            s["timestamp"].as_i64()?,
            num(&s["sumOpenInterest"]).filter(|x| *x > 0.0)?,
        ))
    };
    let samples: HashMap<i64, f64> = interest.iter().filter_map(sample).collect();
    let mut open_interest = 0.0;
    let bar = |k: &Value| {
        let time = k[0].as_i64()?;
        let (high, low, close) = (num(&k[2])?, num(&k[3])?, num(&k[4])?);
        let (volume, buy_volume) = (num(&k[5])?, num(&k[9])?);
        if high <= 0.0 || low <= 0.0 || close <= 0.0 {
            return None;
        }
        open_interest = *samples
            .get(&(time + period_ms))
            .or_else(|| samples.get(&time))
            .unwrap_or(&open_interest);
        Some(Bar {
            time,
            high,
            low,
            close,
            volume,
            buy_volume,
            open_interest,
        })
    };
    Ok(klines.iter().filter_map(bar).collect())
}

/// Price range covered by the bins, widened so the nearer leverage tiers are visible.
struct Range {
    min: f64,
    max: f64,
}

impl Range {
    fn of(bars: &[Bar], last: f64) -> Range {
        let low = bars.iter().map(|b| b.low).fold(f64::INFINITY, f64::min);
        let high = bars
            .iter()
            .map(|b| b.high)
            .fold(f64::NEG_INFINITY, f64::max);
        let pad = ((high - low) * 0.35).max(last * 0.02);
        Range {
            min: (low - pad).min(last * 0.96).max(0.0),
            max: (high + pad).max(last * 1.04),
        }
    }

    fn bin(&self, price: f64) -> Option<usize> {
        let bin = ((price - self.min) / (self.max - self.min) * BINS as f64).floor();
        (0.0..BINS as f64).contains(&bin).then_some(bin as usize)
    }

    fn price(&self, bin: f64, bins: usize) -> f64 {
        self.min + (bin + 0.5) / bins as f64 * (self.max - self.min)
    }
}

/// Notional still waiting in each price bin after one bar. f32, like the original's
/// Float32Array, so the rounded sums agree.
struct Column {
    long: [f32; BINS],
    short: [f32; BINS],
}

fn build(bars: &[Bar], range: &Range) -> Vec<Column> {
    let (mut long, mut short) = ([0f64; BINS], [0f64; BINS]);
    let mut previous = 0.0;
    let mut out = Vec::with_capacity(bars.len());
    for bar in bars {
        // Price trading through a level liquidates whatever waits there.
        long[range.bin(bar.low).unwrap_or(0)..].fill(0.0);
        short[..=range.bin(bar.high).unwrap_or(BINS - 1)].fill(0.0);

        let interest = bar.open_interest;
        if interest > 0.0 && previous > 0.0 {
            if interest > previous {
                let entry = (bar.high + bar.low + bar.close) / 3.0;
                let notional = (interest - previous) * entry;
                let buy_share = if bar.volume > 0.0 {
                    (bar.buy_volume / bar.volume).clamp(0.0, 1.0)
                } else {
                    0.5
                };
                for (leverage, weight) in TIERS {
                    if let Some(b) = range.bin(entry * (1.0 - 1.0 / leverage + MAINTENANCE_MARGIN))
                    {
                        long[b] += notional * buy_share * weight;
                    }
                    if let Some(b) = range.bin(entry * (1.0 + 1.0 / leverage - MAINTENANCE_MARGIN))
                    {
                        short[b] += notional * (1.0 - buy_share) * weight;
                    }
                }
            } else {
                long.iter_mut()
                    .chain(&mut short)
                    .for_each(|v| *v *= interest / previous);
            }
        }
        if interest > 0.0 {
            previous = interest;
        }
        out.push(Column {
            long: long.map(|v| v as f32),
            short: short.map(|v| v as f32),
        });
    }
    out
}

fn view(
    symbol: &str,
    window: &Window,
    bars: &[Bar],
    levels: usize,
    columns: usize,
) -> Result<Value, String> {
    let last_bar = bars
        .last()
        .filter(|_| bars.len() >= 3)
        .ok_or_else(|| format!("Binance returned too little history for {symbol}."))?;
    let last = last_bar.close;
    let range = Range::of(bars, last);
    let map = build(bars, &range);
    let now = &map[map.len() - 1];
    let decimals = (5 - last.log10().floor() as i32).clamp(2, 10);
    let price = |x: f64| number(fixed(x, decimals));
    let distance = |x: f64| number(sig((x - last) / last * 100.0, 3));
    let total = |side: &[f32]| side.iter().map(|v| *v as f64).sum::<f64>();
    let (longs, shorts) = (total(&now.long), total(&now.short));

    // The heaviest level on one side of price, pooled with two bins either way so a band reads as one.
    let magnet = |side: &[f32; BINS], above: bool, label: &str| {
        let mut best: Option<(f64, f64)> = None;
        for b in 0..BINS {
            let p = range.price(b as f64, BINS);
            if side[b] > 0.0 && if above { p > last } else { p < last } {
                let pooled = total(&side[b.saturating_sub(2)..(b + 3).min(BINS)]);
                if best.is_none_or(|(_, n)| pooled > n) {
                    best = Some((p, pooled));
                }
            }
        }
        best.map(|(p, n)| json!({ "price": price(p), "distance_pct": distance(p), "notional": usd(n), "notional_usd": number(round(n)), "side": label }))
    };

    // Adjacent non-empty bins read as one band, priced at its heaviest bin.
    let bands = |side: &[f32; BINS], above: bool| -> Value {
        struct Band {
            price: f64,
            peak: f64,
            low: f64,
            high: f64,
            notional: f64,
        }
        let half = (range.max - range.min) / BINS as f64 / 2.0;
        let mut bands: Vec<Band> = vec![];
        let mut open = false;
        for (b, v) in side.iter().map(|v| *v as f64).enumerate() {
            let p = range.price(b as f64, BINS);
            let inside = v > 0.0 && if above { p > last } else { p < last };
            if inside && !open {
                bands.push(Band {
                    price: p,
                    peak: v,
                    low: p - half,
                    high: p + half,
                    notional: 0.0,
                });
            }
            if let Some(band) = bands.last_mut().filter(|_| inside) {
                if v > band.peak {
                    (band.peak, band.price) = (v, p);
                }
                band.high = p + half;
                band.notional += v;
            }
            open = inside;
        }
        bands.sort_by(|a, b| b.notional.total_cmp(&a.notional));
        let row = |b: &Band| {
            json!({
                "price": price(b.price), "from": price(b.low), "to": price(b.high), "distance_pct": distance(b.price),
                "notional_usd": number(round(b.notional)), "notional": usd(b.notional),
            })
        };
        bands.iter().take(levels).map(row).collect()
    };

    // A coarse price × time grid of the waiting notional, newest column last.
    let columns = columns.min(map.len());
    let step = map.len() as f64 / columns as f64;
    let picked: Vec<usize> = (1..=columns)
        .map(|c| (round(c as f64 * step) as usize - 1).min(map.len() - 1))
        .collect();
    let grid = |c: &usize| {
        let mut row = [0f64; GRID_ROWS];
        for b in 0..BINS {
            row[b * GRID_ROWS / BINS] += map[*c].long[b] as f64 + map[*c].short[b] as f64;
        }
        row.map(|v| number(round(v)))
    };

    Ok(json!({
        "symbol": symbol,
        "source": format!("Binance USDⓈ-M {symbol}: {} klines (taker buy volume) and open interest history", window.period),
        "window": window.name,
        "bar": window.period,
        "bars": bars.len(),
        "as_of": iso(last_bar.time + window.period_ms),
        "last": price(last),
        "model": {
            "leverage_tiers": TIERS.map(|(leverage, weight)| json!({ "leverage": number(leverage), "weight": weight })),
            "maintenance_margin": MAINTENANCE_MARGIN,
            "note": "An estimate, not exchange data: rising open interest adds positions at the bar's typical price, split long/short by taker buy share and spread over the leverage tiers; a level is cleared once price trades through it and shrinks when open interest falls.",
        },
        "totals": {
            "longs_at_risk_usd": number(round(longs)), "longs_at_risk": usd(longs),
            "shorts_at_risk_usd": number(round(shorts)), "shorts_at_risk": usd(shorts),
        },
        "magnet_above": magnet(&now.short, true, "short liquidations (forced buys)"),
        "magnet_below": magnet(&now.long, false, "long liquidations (forced sells)"),
        "short_levels_above": bands(&now.short, true),
        "long_levels_below": bands(&now.long, false),
        "heatmap": {
            "note": "Estimated liquidation notional (USD, long + short) still waiting in each price row at each time; rows ascend in price.",
            "row_prices": (0..GRID_ROWS).map(|r| price(range.price(r as f64, GRID_ROWS))).collect::<Value>(),
            "columns": picked.iter().map(|c| json!(iso(bars[*c].time))).collect::<Value>(),
            "values": picked.iter().map(|c| json!(grid(c))).collect::<Value>(),
        },
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The same klines through order-flow-mcp itself (tests/gen_fixtures.ts) must give the same output.
    #[test]
    fn matches_order_flow_mcp() {
        let f: Value =
            serde_json::from_str(include_str!("../../tests/fixtures/liquidation.json")).unwrap();
        let bars = read_bars(&f["klines"], &f["oi"], 300_000).unwrap();
        let mut ours = view("BTCUSDT", &WINDOWS[0], &bars, 5, 12).unwrap();
        for key in ["magnet_above", "magnet_below"] {
            // An extra field: the original gives the amount only as text.
            assert!(
                ours[key]
                    .as_object_mut()
                    .unwrap()
                    .remove("notional_usd")
                    .unwrap()
                    .as_i64()
                    > Some(1_000_000)
            );
        }
        for (key, expected) in f["view"].as_object().unwrap() {
            assert_eq!(&ours[key], expected, "{key}");
        }
    }

    #[test]
    fn rejects_short_or_odd_history() {
        assert!(read_bars(&json!({ "code": -1121 }), &json!([]), 300_000).is_err());
        assert!(view("BTCUSDT", &WINDOWS[0], &[], 5, 12).is_err());
    }
}
