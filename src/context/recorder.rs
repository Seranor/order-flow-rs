//! Takes the five-minute snapshots.

use super::SLOT_MS;
use super::store::{CoinInterest, Row, Store, time_text};
use crate::flow::liquidation::Levels;
use crate::flow::market::{BASES, Hub};
use crate::num::{now_ms, pct};
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::{Instant, sleep, timeout_at};

/// Slower exchanges report trades a few seconds late.
const AFTER_SLOT_MS: i64 = 20_000;
/// Consumers read 45 s after the slot, so a slow Binance must not hold the snapshot back.
const LIQUIDATION_TIMEOUT: Duration = Duration::from_secs(15);

/// Runs forever.
pub async fn run(hub: Arc<Hub>, levels: Arc<Levels>, store: Arc<Store>) {
    loop {
        let slot = next_slot(now_ms());
        while let Some(wait) = u64::try_from(slot + AFTER_SLOT_MS - now_ms())
            .ok()
            .filter(|ms| *ms > 0)
        {
            sleep(Duration::from_millis(wait)).await;
        }
        match snapshot(&hub, &levels, &store, slot).await {
            Ok(n) if n == BASES.len() * 2 => {}
            Ok(n) => eprintln!(
                "[order-flow-rs] snapshot {}: only {n} markets had data",
                time_text(slot)
            ),
            Err(e) => eprintln!(
                "[order-flow-rs] snapshot {} not saved: {e}",
                time_text(slot)
            ),
        }
    }
}

/// The first slot whose snapshot is still to be taken.
fn next_slot(now: i64) -> i64 {
    ((now - AFTER_SLOT_MS).div_euclid(SLOT_MS) + 1) * SLOT_MS
}

/// Returns the number of markets saved.
async fn snapshot(hub: &Hub, levels: &Levels, store: &Store, slot: i64) -> Result<usize, String> {
    let captured_at = time_text(now_ms());
    let (mut rows, mut interest) = (vec![], vec![]);
    for base in BASES {
        for kind in ["perp", "spot"] {
            let (market, _) = hub.open(base, Some(kind))?;
            // Not the current time: windows that start on the same second every five minutes
            // follow each other without losing the rest of a one-second bar.
            let snapshot = market.snapshot_at(slot + AFTER_SLOT_MS);
            let Some(mut row) = row(&snapshot, slot, base, kind, &captured_at) else {
                continue;
            };
            if let Some(okx) = market.okx().filter(|_| kind == "perp") {
                row.oi_usd = okx.open_interest.map(|coins| coins * row.price);
                row.funding_pct = okx.funding_rate.and_then(|rate| pct(rate, 5));
                interest.extend(okx.open_interest.map(|coins| CoinInterest {
                    symbol: base,
                    coins,
                    mark: okx.mark,
                }));
            }
            rows.push(row);
        }
    }
    let deadline = Instant::now() + LIQUIDATION_TIMEOUT;
    for row in rows.iter_mut().filter(|r| r.market == "perp") {
        let symbol = format!("{}USDT", row.symbol);
        let estimate = timeout_at(deadline, levels.view(&symbol, "24h", 5, 12)).await;
        add_liquidation(row, estimate.unwrap_or_else(|_| Err("timed out".into())));
    }
    store.save(&rows, &interest).map_err(|e| e.to_string())?;
    Ok(rows.len())
}

fn row(snapshot: &Value, slot: i64, base: &str, market: &str, captured_at: &str) -> Option<Row> {
    let (flow, session) = (&snapshot["flow"]["last_5m"], &snapshot["session"]);
    Some(Row {
        slot,
        symbol: base.into(),
        market: market.into(),
        captured_at: captured_at.into(),
        price: snapshot["price"]["last"].as_f64()?,
        delta: flow["delta"].as_f64()?,
        volume: flow["volume"].as_f64()?,
        covered_s: flow["covered_s"].as_f64()?,
        session_cvd: session["delta"].as_f64(),
        buy_pct: flow["buy_pct"].as_f64(),
        vwap: session["vwap"].as_f64(),
        stream_age_s: snapshot["stream_age_s"].as_f64(),
        oi_usd: None,
        funding_pct: None,
        liq_above_price: None,
        liq_above_usd: None,
        liq_below_price: None,
        liq_below_usd: None,
        liq_source: None,
    })
}

fn add_liquidation(row: &mut Row, estimate: Result<Value, String>) {
    match estimate {
        Ok(view) => {
            let (above, below) = (&view["magnet_above"], &view["magnet_below"]);
            row.liq_above_price = above["price"].as_f64();
            row.liq_above_usd = above["notional_usd"].as_f64();
            row.liq_below_price = below["price"].as_f64();
            row.liq_below_usd = below["notional_usd"].as_f64();
            row.liq_source = view["source"].as_str().map(String::from);
        }
        Err(e) => row.liq_source = Some(format!("unavailable: {e}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::flow::market::Market;
    use serde_json::json;

    #[test]
    fn waits_for_the_slot_to_settle() {
        let slot = 1_797_907_800_000;
        assert_eq!(next_slot(slot - 1), slot);
        assert_eq!(next_slot(slot + AFTER_SLOT_MS - 1), slot);
        assert_eq!(next_slot(slot + AFTER_SLOT_MS), slot + SLOT_MS);
    }

    #[test]
    fn reads_a_snapshot_and_skips_a_market_without_trades() {
        let snapshot = json!({
            "price": { "last": 45_451.6 }, "stream_age_s": 14, "session": { "delta": -5.6, "vwap": 45_447.6 },
            "flow": { "last_5m": { "delta": -5.6278, "volume": 37.351, "covered_s": 28, "buy_pct": 42.5 } },
        });
        let mut r = row(&snapshot, 0, "BTC", "perp", "now").unwrap();
        assert_eq!(
            (r.price, r.delta, r.covered_s, r.session_cvd),
            (45_451.6, -5.6278, 28.0, Some(-5.6))
        );
        add_liquidation(
            &mut r,
            Ok(
                json!({ "source": "s", "magnet_above": { "price": 46_768.22, "notional_usd": 15_330_000 }, "magnet_below": null }),
            ),
        );
        assert_eq!(
            (r.liq_above_usd, r.liq_below_price),
            (Some(15_330_000.0), None)
        );
        add_liquidation(&mut r, Err("refused".into()));
        assert_eq!(r.liq_source.unwrap(), "unavailable: refused");
        assert_eq!(
            row(&json!({ "status": "no_data_yet" }), 0, "BTC", "spot", "now"),
            None
        );
    }

    #[tokio::test]
    async fn a_market_that_has_no_data_writes_nothing() {
        let market = Market::new("BTC", true);
        assert_eq!(row(&market.snapshot_json(), 0, "BTC", "spot", "now"), None);
    }
}
