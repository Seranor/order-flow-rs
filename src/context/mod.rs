//! The trading system's order-flow context: a snapshot of every market every five
//! minutes, kept in SQLite and served as one JSON document per symbol. Built on
//! `crate::flow`, which knows nothing about this module.

pub mod api;
pub mod recorder;
pub mod store;

use crate::num::now_ms;
use serde_json::{Value, json};
use store::Row;

pub const SLOT_MS: i64 = 300_000;
const MINUTE_MS: i64 = 60_000;
/// The longest window, plus room for an hour-old comparison.
const HISTORY_MS: i64 = 4 * 60 * MINUTE_MS;
const STALE_AFTER_MIN: f64 = 15.0;

/// The latest state of one symbol from its stored snapshots, or None without any.
pub fn latest(store: &store::Store, base: &str) -> rusqlite::Result<Option<Value>> {
    let now = now_ms();
    Ok(build(base, &store.since(base, now - HISTORY_MS)?, now))
}

/// Shares are in percent; spot and perpetual are never mixed.
fn build(base: &str, rows: &[Row], now: i64) -> Option<Value> {
    let of = |market: &str| {
        rows.iter()
            .filter(|r| r.market == market)
            .collect::<Vec<_>>()
    };
    let (spot, perp) = (of("spot"), of("perp"));
    let slot = rows.iter().map(|r| r.slot).max()?;
    let age = ((now - slot) as f64 / MINUTE_MS as f64).max(0.0);
    let (oi15, oi60) = (oi_change(&perp, 15), oi_change(&perp, 60));

    let mut notes = vec![];
    let (spot15, perp15) = (window(&spot, 15), window(&perp, 15));
    if let (Some(s), Some(p)) = (&spot15, &perp15) {
        let gap = p.buy_pct - s.buy_pct;
        if gap.abs() >= 10.0 {
            notes.push(format!(
                "现货/永续背离：15m 主动买占比永续 {:.1}% vs 现货 {:.1}%（差 {gap:+.1}pp）",
                p.buy_pct, s.buy_pct
            ));
        }
    }
    if let Some(p) = &perp15 {
        if p.buy_pct >= 55.0 && p.price_change_pct < 0.0 {
            notes.push("上方吸收嫌疑：永续主动买占优但 15m 价格不涨反跌".into());
        }
        if p.buy_pct <= 45.0 && p.price_change_pct > 0.0 {
            notes.push("下方吸收嫌疑：永续主动卖占优但 15m 价格不跌反涨".into());
        }
    }
    if age > STALE_AFTER_MIN {
        notes.push(format!("数据已过期 {age:.0} 分钟，订单流结论降级参考"));
    }
    if let Some(oi) = oi15.filter(|x| x.abs() > 1.0) {
        notes.push(format!(
            "OI 15m 变化 {oi:+.2}% 异常大，聚合口径可能含场所构成变化，定性降级参考"
        ));
    }

    let last = perp.last();
    Some(json!({
        "symbol": format!("{base}USDT"),
        "available": true,
        "slot": store::time_text(slot),
        "ageMin": age,
        "stale": age > STALE_AFTER_MIN,
        "spot": leg("spot", &spot),
        "perp": leg("perp", &perp),
        "oiUsd": last.and_then(|r| r.oi_usd),
        "oiChange15mPct": oi15,
        "oiChange60mPct": oi60,
        "fundingPct": last.and_then(|r| r.funding_pct),
        "liqAbovePrice": last.and_then(|r| r.liq_above_price),
        "liqAboveUsd": last.and_then(|r| r.liq_above_usd),
        "liqBelowPrice": last.and_then(|r| r.liq_below_price),
        "liqBelowUsd": last.and_then(|r| r.liq_below_usd),
        "label": perp15.map_or("中性混合（无永续数据）", |p| label(p.buy_pct, oi15)),
        "notes": notes,
        "caliber": "5分钟一期快照，slot为窗口结束(UTC)；现货/永续分开；永续Delta/CVD为多所聚合单位，只看方向与主动买占比；sessionCvd自串流重启起累计，带streamAgeS；coveredS<240覆盖不足应降级",
    }))
}

struct Window {
    minutes: i64,
    delta: f64,
    volume: f64,
    buy_pct: f64,
    price_change_pct: f64,
}

impl Window {
    fn json(&self) -> Value {
        json!({
            "minutes": self.minutes, "delta": self.delta, "volume": self.volume,
            "buyPct": self.buy_pct, "priceChangePct": self.price_change_pct,
        })
    }
}

/// The snapshots of the last `minutes`. Missing ones make it shorter; older ones never
/// fill the gap. The price change runs from the first snapshot's price to the last's.
fn window(rows: &[&Row], minutes: i64) -> Option<Window> {
    let last = rows.last()?;
    let start = rows.partition_point(|r| r.slot <= last.slot - minutes * MINUTE_MS);
    let rows = &rows[start..];
    let delta: f64 = rows.iter().map(|r| r.delta).sum();
    let volume: f64 = rows.iter().map(|r| r.volume).sum();
    Some(Window {
        minutes: rows.len() as i64 * SLOT_MS / MINUTE_MS,
        delta,
        volume,
        buy_pct: if volume > 0.0 {
            50.0 * (1.0 + delta / volume)
        } else {
            50.0
        },
        price_change_pct: (last.price - rows[0].price) / rows[0].price * 100.0,
    })
}

fn leg(market: &str, rows: &[&Row]) -> Option<Value> {
    let last = rows.last()?;
    let window = |minutes| window(rows, minutes).map(|w| w.json());
    Some(json!({
        "market": market,
        "latestSlot": store::time_text(last.slot),
        "price": last.price,
        "vwap": last.vwap,
        "coveredS": last.covered_s,
        "streamAgeS": last.stream_age_s,
        "sessionCvd": last.session_cvd,
        "w5m": window(5),
        "w15m": window(15),
        "w60m": window(60),
    }))
}

/// Change in dollar open interest (%) against the snapshot exactly `minutes` earlier.
fn oi_change(rows: &[&Row], minutes: i64) -> Option<f64> {
    let last = rows.last()?;
    let before = rows
        .iter()
        .find(|r| r.slot == last.slot - minutes * MINUTE_MS)?
        .oi_usd?;
    (before > 0.0).then_some((last.oi_usd? - before) / before * 100.0)
}

/// Who is behind the move: aggressive share × open interest, both over 15 minutes.
fn label(buy_pct: f64, oi_change: Option<f64>) -> &'static str {
    let Some(oi) = oi_change else {
        return "中性混合（OI 数据不足）";
    };
    match (buy_pct, oi) {
        _ if buy_pct >= 55.0 && oi >= 0.05 => "新多进场",
        _ if buy_pct <= 45.0 && oi >= 0.05 => "新空进场",
        _ if buy_pct >= 55.0 && oi <= -0.05 => "空头回补",
        _ if buy_pct <= 45.0 && oi <= -0.05 => "多头投降",
        _ => "中性混合",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn close(ours: &Value, expected: &Value) -> bool {
        match (ours, expected) {
            (Value::Number(a), Value::Number(b)) => {
                let (a, b) = (a.as_f64().unwrap(), b.as_f64().unwrap());
                (a - b).abs() <= 1e-9 * b.abs().max(1.0)
            }
            (Value::Object(a), Value::Object(b)) => {
                b.iter().all(|(k, v)| a.get(k).is_some_and(|x| close(x, v)))
            }
            _ => ours == expected,
        }
    }

    /// The Python gateway's answers for the same snapshots (tests/gen_context.py).
    #[test]
    fn matches_the_python_gateway() {
        let f: Value =
            serde_json::from_str(include_str!("../../tests/fixtures/context.json")).unwrap();
        let cases = f.as_array().unwrap();
        for (i, case) in cases.iter().enumerate() {
            let rows: Vec<Row> = case["rows"]
                .as_array()
                .unwrap()
                .iter()
                .map(Row::from_fixture)
                .collect();
            let ours = build("BTC", &rows, case["now"].as_i64().unwrap()).unwrap();
            for (key, expected) in case["context"].as_object().unwrap() {
                assert!(
                    close(&ours[key], expected),
                    "case {i} {key}: {} != {expected}",
                    ours[key]
                );
            }
        }
        assert!(cases.len() >= 50);
    }

    #[test]
    fn a_gap_shortens_the_window_instead_of_reaching_back() {
        let row = |minute: i64, oi: f64| Row {
            slot: minute * MINUTE_MS,
            market: "perp".into(),
            oi_usd: Some(oi),
            ..Row::sample()
        };
        let rows = [row(0, 100.0), row(5, 100.0), row(60, 200.0), row(65, 200.0)];
        let c = build("BTC", &rows, 66 * MINUTE_MS).unwrap();
        assert_eq!(
            (&c["perp"]["w15m"]["minutes"], &c["perp"]["w60m"]["minutes"]),
            (&json!(10), &json!(10))
        );
        assert_eq!(
            (&c["oiChange15mPct"], &c["oiChange60mPct"]),
            (&Value::Null, &json!(100.0))
        );
        assert_eq!(c["label"], "中性混合（OI 数据不足）");
        assert!(build("BTC", &[], 0).is_none());
    }
}
