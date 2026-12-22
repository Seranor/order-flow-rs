//! Live markets: the shared state each exchange connection writes to and the MCP
//! tools read from.

use super::engine::{Engine, Trade};
use super::stream;
use super::venue::{Derivatives, Venue};
use crate::num::{fixed, iso, json, now_ms, pct, round, sig};
use serde_json::{Map, Value, json};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

/// Every exchange was checked live for these. KuCoin is left out: it answers 403.
pub const BASES: [&str; 2] = ["BTC", "ETH"];
const WARM_UP_MS: i64 = 60_000;
/// OKX sends prices several times a second, so older values mean the connection is down.
const DERIVATIVES_MAX_AGE_MS: i64 = 180_000;
/// How long after its start a market still waits for slow exchanges.
const SETTLE_MS: i64 = 15_000;

/// Snapshot fields the original fills and this server leaves null.
const NOT_COMPUTED: [&str; 9] = [
    "price.mid",
    "price.spread_bps",
    "volume_profile",
    "order_book",
    "derivatives",
    "liquidations_5m",
    "big_trades_5m",
    "recent_micro_events",
    "signals",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status {
    Connecting,
    Live,
    Error,
}

struct Connection {
    venue: Venue,
    status: Status,
    error: Option<String>,
    last_data: Option<i64>,
}

struct State {
    engine: Engine,
    connections: Vec<Connection>,
    okx: Derivatives,
    okx_updated: i64,
}

pub struct Market {
    pub base: &'static str,
    pub spot: bool,
    started: i64,
    state: Mutex<State>,
}

impl Market {
    pub fn new(base: &'static str, spot: bool) -> Self {
        let venues: &[Venue] = if spot { &Venue::SPOT } else { &Venue::PERP };
        let connecting = |v: &Venue| Connection {
            venue: *v,
            status: Status::Connecting,
            error: None,
            last_data: None,
        };
        let state = State {
            engine: Engine::default(),
            connections: venues.iter().map(connecting).collect(),
            okx: Derivatives::default(),
            okx_updated: 0,
        };
        Market {
            base,
            spot,
            started: now_ms(),
            state: Mutex::new(state),
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect("market state lock")
    }

    pub fn symbol(&self) -> String {
        format!("{}USDT", self.base)
    }

    fn venues(&self) -> Vec<&'static str> {
        self.state()
            .connections
            .iter()
            .map(|c| c.venue.id())
            .collect()
    }

    pub fn key(&self) -> String {
        let (kind, selection) = self.kind();
        format!("{}|{kind}|{selection}", self.symbol())
    }

    fn kind(&self) -> (&'static str, &'static str) {
        if self.spot {
            ("spot", "all-spot")
        } else {
            ("perpetual", "all-perps")
        }
    }

    fn age_ms(&self) -> i64 {
        now_ms() - self.started
    }

    // ─── written by the exchange connections ───

    pub fn on_trades(&self, venue: Venue, trades: &[Trade]) {
        let mut state = self.state();
        for t in trades {
            state.engine.on_trade(venue, *t);
        }
        if let Some(c) = state.connections.iter_mut().find(|c| c.venue == venue) {
            c.last_data = Some(now_ms());
        }
    }

    pub fn on_derivatives(&self, update: Derivatives) {
        let mut state = self.state();
        state.okx.merge(update);
        state.okx_updated = now_ms();
    }

    /// `error` replaces the last one; Live clears it.
    pub fn set_status(&self, venue: Venue, status: Status, error: Option<String>) {
        if let Some(c) = self
            .state()
            .connections
            .iter_mut()
            .find(|c| c.venue == venue)
        {
            c.error = if status == Status::Live {
                None
            } else {
                error.or(c.error.take())
            };
            c.status = status;
        }
    }

    // ─── read by the MCP tools and the recorder ───

    /// OKX open interest, funding and prices; None when nothing recent has arrived.
    pub fn okx(&self) -> Option<Derivatives> {
        let state = self.state();
        (now_ms() - state.okx_updated <= DERIVATIVES_MAX_AGE_MS).then_some(state.okx)
    }

    fn ready(&self) -> bool {
        self.state().engine.has_trades()
    }

    /// Every exchange has delivered a trade or failed.
    fn settled(&self) -> bool {
        self.state()
            .connections
            .iter()
            .all(|c| c.last_data.is_some() || c.status == Status::Error)
    }

    /// Give a young market up to `wait` from its start to receive its first trades.
    pub async fn wait_ready(&self, wait: Duration) -> bool {
        let deadline = self.started + wait.as_millis() as i64;
        while now_ms() < deadline
            && !(self.ready() && (self.settled() || self.age_ms() > SETTLE_MS))
        {
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
        self.ready()
    }

    fn header(&self) -> Map<String, Value> {
        let (kind, selection) = self.kind();
        let mut out = Map::new();
        let market = json!({ "symbol": self.symbol(), "market_type": kind, "venue_selection": selection, "venues": self.venues() });
        out.insert("market".into(), market);
        out.insert("as_of".into(), json!(iso(now_ms())));
        out.insert("streaming_since".into(), json!(iso(self.started)));
        out.insert(
            "stream_age_s".into(),
            json(round(self.age_ms() as f64 / 1000.0)),
        );
        out.insert(
            "warming_up".into(),
            json!(!self.ready() || self.age_ms() < WARM_UP_MS),
        );
        out.insert("tick_size".into(), json(self.state().engine.tick()));
        out
    }

    fn connections_json(&self) -> Value {
        let now = now_ms();
        let row = |c: &Connection| {
            let status = match c.status {
                Status::Connecting => "connecting",
                Status::Live => "live",
                Status::Error => "error",
            };
            let mut row = json!({ "venue": c.venue.id(), "status": status });
            if let Some(e) = &c.error {
                row["error"] = json!(e);
            }
            row["last_data_s_ago"] = json(
                c.last_data
                    .and_then(|t| fixed((now - t) as f64 / 1000.0, 1)),
            );
            row
        };
        self.state().connections.iter().map(row).collect()
    }

    pub fn no_data_json(&self) -> Value {
        let mut out = self.header();
        out.insert("status".into(), json!("no_data_yet"));
        out.insert("connections".into(), self.connections_json());
        out.insert("hint".into(), json!("The stream is connecting or the venues are unreachable from this server. Retry in a few seconds."));
        out.into()
    }

    pub fn snapshot_json(&self) -> Value {
        self.snapshot_at(now_ms())
    }

    /// The 1, 5 and 15 minute windows end at `end`.
    pub fn snapshot_at(&self, end: i64) -> Value {
        let mut out = self.header();
        let (price, session, flow) = {
            let engine = &self.state().engine;
            (
                engine.price_json(),
                engine.session_json(),
                engine.flow_json(end),
            )
        };
        out.insert("price".into(), price);
        out.insert("session".into(), session);
        out.insert("flow".into(), flow);
        for key in NOT_COMPUTED.into_iter().filter(|k| !k.contains('.')) {
            out.insert(key.into(), Value::Null);
        }
        out.insert("not_computed".into(), json!(NOT_COMPUTED));
        out.insert("connections".into(), self.connections_json());
        out.into()
    }

    pub fn derivatives_json(&self) -> Value {
        let mut out = self.header();
        if self.spot {
            out.insert("derivatives".into(), Value::Null);
            out.insert(
                "note".into(),
                json!("Open interest and funding exist for perpetuals only (market_type=perp)."),
            );
            return out.into();
        }
        let price = |x: Option<f64>| self.state().engine.price(x);
        let venue = |d: Derivatives| {
            json!({
                "venue": Venue::OkxFutures.id(),
                "open_interest": json(d.open_interest.and_then(|x| sig(x, 5))),
                "funding_pct": json(d.funding_rate.and_then(|x| pct(x, 5))),
                "funding_interval_h": json(d.funding_interval_h),
                "next_funding": d.next_funding.and_then(|t| iso(t as i64)),
                "mark": price(d.mark),
                "index": price(d.index),
            })
        };
        out.insert("aggregate".into(), Value::Null);
        out.insert("venues".into(), self.okx().map(venue).into_iter().collect());
        out.insert("note".into(), json!("OKX only; open interest is in base units. aggregate, oi_changes and oi_history are not computed."));
        out.into()
    }
}

/// Every market streaming on this server.
pub struct Hub {
    http: reqwest::Client,
    markets: Mutex<Vec<Arc<Market>>>,
}

impl Hub {
    pub fn new(http: reqwest::Client) -> Self {
        Hub {
            http,
            markets: Mutex::default(),
        }
    }

    pub fn keys(&self) -> Vec<String> {
        self.markets
            .lock()
            .expect("hub lock")
            .iter()
            .map(|m| m.key())
            .collect()
    }

    /// The market for a request, started on first use; true when this call started it.
    pub fn open(
        &self,
        symbol: &str,
        market_type: Option<&str>,
    ) -> Result<(Arc<Market>, bool), String> {
        let base = resolve(symbol)?;
        let spot = match market_type.unwrap_or("perp") {
            "perp" | "perpetual" => false,
            "spot" => true,
            other => {
                return Err(format!(
                    "Unknown market_type \"{other}\". Use perp or spot."
                ));
            }
        };
        let mut markets = self.markets.lock().expect("hub lock");
        if let Some(m) = markets.iter().find(|m| m.base == base && m.spot == spot) {
            return Ok((m.clone(), false));
        }
        let market = Arc::new(Market::new(base, spot));
        for venue in if spot {
            &Venue::SPOT[..]
        } else {
            &Venue::PERP[..]
        } {
            tokio::spawn(stream::run(market.clone(), *venue, self.http.clone()));
        }
        markets.push(market.clone());
        Ok((market, true))
    }

    pub fn watch(&self, symbol: &str, market_type: Option<&str>) -> Value {
        match self.open(symbol, market_type) {
            Ok((m, started)) => {
                json!({ "symbol": m.symbol(), "key": m.key(), "venues": m.venues(), "started": started, "stream_age_s": json(round(m.age_ms() as f64 / 1000.0)) })
            }
            Err(e) => json!({ "symbol": symbol, "error": e }),
        }
    }
}

/// "btc", "ETH-PERP", "btc/usdt", "XBTUSD" → "BTC" / "ETH".
pub fn resolve(symbol: &str) -> Result<&'static str, String> {
    let mut s: String = symbol
        .to_uppercase()
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .collect();
    for suffixes in [
        &["PERPETUAL", "PERP", "SWAP", "SPOT"][..],
        &["USDT", "USDC", "USD"][..],
    ] {
        if let Some(stripped) = suffixes.iter().find_map(|x| s.strip_suffix(x)) {
            s = stripped.into();
        }
    }
    let wanted = if s == "XBT" { "BTC" } else { &s };
    BASES.into_iter().find(|b| *b == wanted).ok_or_else(|| {
        format!(
            "{symbol} is not supported. This server streams {}.",
            BASES.join(" and ")
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_symbols() {
        for s in [
            "btc",
            "BTCUSDT",
            "BTC-PERP",
            "btc/usdt",
            "XBTUSD",
            "BTC-USDT-SWAP",
        ] {
            assert_eq!(resolve(s), Ok("BTC"), "{s}");
        }
        assert_eq!(resolve("eth"), Ok("ETH"));
        assert!(resolve("SOL").is_err() && resolve("").is_err());
    }

    #[test]
    fn connection_errors_show_until_live_again() {
        let m = Market::new("BTC", false);
        let okx = |m: &Market| m.connections_json().as_array().unwrap()[2].clone();
        m.set_status(Venue::OkxFutures, Status::Error, Some("boom".into()));
        m.set_status(Venue::OkxFutures, Status::Connecting, None);
        assert_eq!(
            okx(&m),
            json!({ "venue": "okx-futures", "status": "connecting", "error": "boom", "last_data_s_ago": null })
        );
        m.set_status(Venue::OkxFutures, Status::Live, None);
        assert_eq!(
            okx(&m),
            json!({ "venue": "okx-futures", "status": "live", "last_data_s_ago": null })
        );
    }

    #[test]
    fn derivatives_use_the_original_field_names() {
        let m = Market::new("BTC", false);
        assert_eq!(m.derivatives_json()["venues"], json!([]));
        m.on_trades(
            Venue::OkxFutures,
            &[Trade {
                time: 1,
                price: 45_566.4,
                qty: 0.1,
                buy: true,
            }],
        );
        m.on_derivatives(Derivatives {
            open_interest: Some(31484.4396),
            mark: Some(45_566.14),
            ..Default::default()
        });
        m.on_derivatives(Derivatives {
            funding_rate: Some(0.0000240986),
            ..Default::default()
        });
        let okx = m.derivatives_json()["venues"][0].clone();
        assert_eq!(
            (
                &okx["venue"],
                &okx["open_interest"],
                &okx["mark"],
                &okx["funding_pct"]
            ),
            (
                &json!("okx-futures"),
                &json!(31484),
                &json!(45566.1),
                &json!(0.00241)
            )
        );
        m.state().okx_updated -= DERIVATIVES_MAX_AGE_MS + 1_000;
        assert_eq!(m.derivatives_json()["venues"], json!([]));
    }

    #[test]
    fn windows_five_minutes_apart_count_every_trade_once() {
        let m = Market::new("BTC", true);
        let window_after = |end: i64| {
            for time in (end - 300_000..end).step_by(500) {
                let trade = Trade {
                    time: time + 250,
                    price: 100.0,
                    qty: 1.0,
                    buy: true,
                };
                m.on_trades(Venue::BinanceSpot, &[trade]);
            }
            let window = m.snapshot_at(end)["flow"]["last_5m"].clone();
            (window["covered_s"].clone(), window["volume"].clone())
        };
        let end = 1_797_907_820_000;
        assert_eq!(window_after(end), (json!(300), json!(600)));
        assert_eq!(window_after(end + 300_000), (json!(300), json!(600)));
    }
}
