//! Five-minute snapshots in SQLite. The tables are the ones the Python collectors
//! wrote, so an existing orderflow.db keeps working, history included.

use chrono::{DateTime, SecondsFormat};
use rusqlite::{Connection, params};
use std::path::Path;
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS snapshots(
    slot TEXT, symbol TEXT, market TEXT, tf_min INTEGER, captured_at TEXT,
    price REAL, delta15m REAL, session_cvd REAL, buy_pct REAL,
    volume15m REAL, vwap REAL, covered_s REAL, stream_age_s REAL,
    oi_okx_usd REAL, funding_pct REAL, liq_above_price REAL, liq_above_usd REAL,
    liq_below_price REAL, liq_below_usd REAL, liq_source TEXT, raw TEXT,
    PRIMARY KEY(slot, symbol, market, tf_min));
CREATE TABLE IF NOT EXISTS oi_snapshots(
    slot TEXT, symbol TEXT, exchange TEXT, inst_id TEXT,
    oi_ccy REAL, oi_contracts_derived REAL, contract_value REAL,
    oi_usd REAL, oi_usd_basis TEXT,
    channel_as_of_utc TEXT, source_ts_utc TEXT, captured_at_utc TEXT,
    is_stale INTEGER, quality TEXT, source_ts_status TEXT, channel_delay_s REAL,
    PRIMARY KEY(slot, symbol, exchange, inst_id));";

/// One market over the five minutes ending at `slot`. The delta15m and volume15m
/// columns hold five-minute values; their names are historical.
#[derive(Clone, Debug, PartialEq)]
pub struct Row {
    /// Milliseconds, UTC.
    pub slot: i64,
    pub symbol: String,
    pub market: String,
    pub captured_at: String,
    pub price: f64,
    pub delta: f64,
    pub volume: f64,
    pub covered_s: f64,
    pub session_cvd: Option<f64>,
    pub buy_pct: Option<f64>,
    pub vwap: Option<f64>,
    pub stream_age_s: Option<f64>,
    pub oi_usd: Option<f64>,
    pub funding_pct: Option<f64>,
    pub liq_above_price: Option<f64>,
    pub liq_above_usd: Option<f64>,
    pub liq_below_price: Option<f64>,
    pub liq_below_usd: Option<f64>,
    pub liq_source: Option<String>,
}

/// OKX open interest in coins: dollar open interest also moves with price.
pub struct CoinInterest {
    pub symbol: &'static str,
    pub coins: f64,
    pub mark: Option<f64>,
}

pub struct Store(Mutex<Connection>);

impl Store {
    pub fn open(path: &Path) -> rusqlite::Result<Store> {
        Store::with(Connection::open(path)?)
    }

    fn with(con: Connection) -> rusqlite::Result<Store> {
        con.busy_timeout(Duration::from_secs(5))?;
        con.execute_batch(&format!(
            "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; {SCHEMA}"
        ))?;
        Ok(Store(Mutex::new(con)))
    }

    fn con(&self) -> MutexGuard<'_, Connection> {
        self.0.lock().expect("database lock")
    }

    pub fn save(&self, rows: &[Row], interest: &[CoinInterest]) -> rusqlite::Result<()> {
        let mut con = self.con();
        let tx = con.transaction()?;
        for r in rows {
            tx.prepare_cached(
                "INSERT OR REPLACE INTO snapshots(slot,symbol,market,tf_min,captured_at,price,delta15m,volume15m,covered_s,\
                 session_cvd,buy_pct,vwap,stream_age_s,oi_okx_usd,funding_pct,liq_above_price,liq_above_usd,liq_below_price,\
                 liq_below_usd,liq_source) VALUES (?,?,?,5,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            )?
            .execute(params![
                time_text(r.slot), r.symbol, r.market, r.captured_at, r.price, r.delta, r.volume, r.covered_s, r.session_cvd,
                r.buy_pct, r.vwap, r.stream_age_s, r.oi_usd, r.funding_pct, r.liq_above_price, r.liq_above_usd,
                r.liq_below_price, r.liq_below_usd, r.liq_source,
            ])?;
        }
        if let Some(r) = rows.first() {
            for i in interest {
                tx.prepare_cached(
                    "INSERT OR REPLACE INTO oi_snapshots(slot,symbol,exchange,inst_id,oi_ccy,oi_usd,oi_usd_basis,captured_at_utc,\
                     is_stale,quality) VALUES (?1,?2,'okx',?2||'-USDT-SWAP',?3,?4,'oi_ccy*okx_mark',?5,0,'ok')",
                )?
                .execute(params![time_text(r.slot), i.symbol, i.coins, i.mark.map(|m| m * i.coins), r.captured_at])?;
            }
        }
        tx.commit()
    }

    /// Five-minute rows of one symbol from `since` on, oldest first.
    pub fn since(&self, symbol: &str, since: i64) -> rusqlite::Result<Vec<Row>> {
        let con = self.con();
        let mut query = con.prepare_cached(
            "SELECT slot,symbol,market,captured_at,price,delta15m,volume15m,covered_s,session_cvd,buy_pct,vwap,stream_age_s,\
             oi_okx_usd,funding_pct,liq_above_price,liq_above_usd,liq_below_price,liq_below_usd,liq_source FROM snapshots \
             WHERE symbol=? AND tf_min=5 AND slot>=? AND price>0 AND delta15m IS NOT NULL AND volume15m IS NOT NULL \
             AND covered_s IS NOT NULL ORDER BY slot, market",
        )?;
        let rows = query.query_map(params![symbol, time_text(since)], |r| {
            let slot: String = r.get(0)?;
            let slot = parse_time(&slot)
                .ok_or_else(|| rusqlite::Error::InvalidParameterName(format!("bad slot {slot}")))?;
            Ok(Row {
                slot,
                symbol: r.get(1)?,
                market: r.get(2)?,
                captured_at: r.get(3)?,
                price: r.get(4)?,
                delta: r.get(5)?,
                volume: r.get(6)?,
                covered_s: r.get(7)?,
                session_cvd: r.get(8)?,
                buy_pct: r.get(9)?,
                vwap: r.get(10)?,
                stream_age_s: r.get(11)?,
                oi_usd: r.get(12)?,
                funding_pct: r.get(13)?,
                liq_above_price: r.get(14)?,
                liq_above_usd: r.get(15)?,
                liq_below_price: r.get(16)?,
                liq_below_usd: r.get(17)?,
                liq_source: r.get(18)?,
            })
        })?;
        rows.collect()
    }

    pub fn last_capture(&self) -> rusqlite::Result<Option<String>> {
        self.con().query_row(
            "SELECT MAX(captured_at) FROM snapshots WHERE tf_min=5",
            [],
            |r| r.get(0),
        )
    }
}

/// "2026-12-22T02:55:00+00:00", the form the slot column sorts by.
pub fn time_text(ms: i64) -> String {
    DateTime::from_timestamp_millis(ms)
        .unwrap_or_default()
        .to_rfc3339_opts(SecondsFormat::Secs, false)
}

pub fn parse_time(text: &str) -> Option<i64> {
    Some(DateTime::parse_from_rfc3339(text).ok()?.timestamp_millis())
}

#[cfg(test)]
impl Row {
    pub fn sample() -> Row {
        Row {
            slot: 1_797_907_800_000,
            symbol: "BTC".into(),
            market: "spot".into(),
            captured_at: "2026-12-22T02:50:20+00:00".into(),
            price: 45_000.0,
            delta: 1.0,
            volume: 10.0,
            covered_s: 300.0,
            session_cvd: Some(5.0),
            buy_pct: Some(55.0),
            vwap: Some(45_001.0),
            stream_age_s: Some(900.0),
            oi_usd: None,
            funding_pct: None,
            liq_above_price: None,
            liq_above_usd: None,
            liq_below_price: None,
            liq_below_usd: None,
            liq_source: None,
        }
    }

    /// [slot, market, price, delta, volume, cvd, vwap, covered, age, oi, funding, liq × 4]
    pub fn from_fixture(v: &serde_json::Value) -> Row {
        let n = |i: usize| v[i].as_f64();
        Row {
            slot: v[0].as_i64().unwrap(),
            market: v[1].as_str().unwrap().into(),
            price: n(2).unwrap(),
            delta: n(3).unwrap(),
            volume: n(4).unwrap(),
            session_cvd: n(5),
            vwap: n(6),
            covered_s: n(7).unwrap(),
            stream_age_s: n(8),
            oi_usd: n(9),
            funding_pct: n(10),
            liq_above_price: n(11),
            liq_above_usd: n(12),
            liq_below_price: n(13),
            liq_below_usd: n(14),
            ..Row::sample()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn saves_replaces_and_reads_back() {
        let store = Store::with(Connection::open_in_memory().unwrap()).unwrap();
        assert_eq!(store.last_capture().unwrap(), None);
        let old = Row {
            slot: Row::sample().slot - 300_000,
            ..Row::sample()
        };
        let perp = Row {
            market: "perp".into(),
            oi_usd: Some(1.4e9),
            liq_source: Some("test".into()),
            ..Row::sample()
        };
        let interest = CoinInterest {
            symbol: "BTC",
            coins: 31_561.0,
            mark: Some(45_000.0),
        };
        store
            .save(
                &[
                    old.clone(),
                    Row {
                        price: 1.0,
                        ..perp.clone()
                    },
                ],
                &[],
            )
            .unwrap();
        store
            .save(&[perp.clone(), Row::sample()], &[interest])
            .unwrap();
        assert_eq!(
            store.since("BTC", old.slot).unwrap(),
            vec![old, perp.clone(), Row::sample()]
        );
        assert_eq!(store.since("BTC", perp.slot).unwrap().len(), 2);
        assert!(store.since("ETH", 0).unwrap().is_empty());
        assert_eq!(store.last_capture().unwrap(), Some(perp.captured_at));
        let inst: (String, f64) = store
            .con()
            .query_row("SELECT inst_id, oi_usd FROM oi_snapshots", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .unwrap();
        assert_eq!(inst, ("BTC-USDT-SWAP".into(), 31_561.0 * 45_000.0));
    }

    #[test]
    fn times_match_the_python_format() {
        assert_eq!(time_text(1_797_907_800_000), "2026-12-22T02:50:00+00:00");
        assert_eq!(
            parse_time("2026-12-22T10:50:00+08:00"),
            Some(1_797_907_800_000)
        );
    }
}
