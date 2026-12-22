//! The exchanges: endpoints, subscriptions and trade parsing. Everything here is
//! wire format; connection handling is in stream.rs.

use crate::engine::Trade;
use chrono::DateTime;
use serde_json::{Value, json};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Venue {
    BinanceFutures,
    BybitFutures,
    OkxFutures,
    Hyperliquid,
    BitgetFutures,
    Deribit,
    GateFutures,
    KrakenFutures,
    HtxFutures,
    BinanceSpot,
    CoinbaseSpot,
    OkxSpot,
    BybitSpot,
    BitgetSpot,
    GateSpot,
    KrakenSpot,
    HtxSpot,
}
use Venue::*;

/// OKX open interest, funding and prices; each message carries some of the fields.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Derivatives {
    /// Base units.
    pub open_interest: Option<f64>,
    pub funding_rate: Option<f64>,
    pub funding_interval_h: Option<f64>,
    pub next_funding: Option<f64>,
    pub mark: Option<f64>,
    pub index: Option<f64>,
}

impl Derivatives {
    pub fn merge(&mut self, new: Derivatives) {
        self.open_interest = new.open_interest.or(self.open_interest);
        self.funding_rate = new.funding_rate.or(self.funding_rate);
        self.funding_interval_h = new.funding_interval_h.or(self.funding_interval_h);
        self.next_funding = new.next_funding.or(self.next_funding);
        self.mark = new.mark.or(self.mark);
        self.index = new.index.or(self.index);
    }
}

#[derive(Debug, PartialEq)]
pub enum Event {
    /// Quantity as sent: contracts where `contract_url` is set, base units otherwise.
    Trade(Trade),
    Derivatives(Derivatives),
    Subscribed,
    Rejected(String),
    /// Send this back (HTX keep-alive).
    Reply(String),
}

impl Venue {
    pub const PERP: [Venue; 9] = [
        BinanceFutures,
        BybitFutures,
        OkxFutures,
        Hyperliquid,
        BitgetFutures,
        Deribit,
        GateFutures,
        KrakenFutures,
        HtxFutures,
    ];
    pub const SPOT: [Venue; 8] = [
        BinanceSpot,
        CoinbaseSpot,
        OkxSpot,
        BybitSpot,
        BitgetSpot,
        GateSpot,
        KrakenSpot,
        HtxSpot,
    ];

    pub fn id(self) -> &'static str {
        match self {
            BinanceFutures => "binance-futures",
            BybitFutures => "bybit-futures",
            OkxFutures => "okx-futures",
            Hyperliquid => "hyperliquid",
            BitgetFutures => "bitget-futures",
            Deribit => "deribit",
            GateFutures => "gate-futures",
            KrakenFutures => "kraken-futures",
            HtxFutures => "htx-futures",
            BinanceSpot => "binance-spot",
            CoinbaseSpot => "coinbase-spot",
            OkxSpot => "okx-spot",
            BybitSpot => "bybit-spot",
            BitgetSpot => "bitget-spot",
            GateSpot => "gate-spot",
            KrakenSpot => "kraken-spot",
            HtxSpot => "htx-spot",
        }
    }

    pub fn url(self) -> &'static str {
        match self {
            // The older /ws path still accepts the subscription but never sends a trade.
            BinanceFutures => "wss://fstream.binance.com/market/ws",
            BinanceSpot => "wss://stream.binance.com:9443/ws",
            BybitFutures => "wss://stream.bybit.com/v5/public/linear",
            BybitSpot => "wss://stream.bybit.com/v5/public/spot",
            // Port 443: OKX announces the retirement of 8443 on every connection.
            OkxFutures | OkxSpot => "wss://ws.okx.com/ws/v5/public",
            Hyperliquid => "wss://api.hyperliquid.xyz/ws",
            BitgetFutures | BitgetSpot => "wss://ws.bitget.com/v2/ws/public",
            Deribit => "wss://www.deribit.com/ws/api/v2",
            GateFutures => "wss://fx-ws.gateio.ws/v4/ws/usdt",
            GateSpot => "wss://api.gateio.ws/ws/v4/",
            KrakenFutures => "wss://futures.kraken.com/ws/v1",
            KrakenSpot => "wss://ws.kraken.com/v2",
            HtxFutures => "wss://api.hbdm.com/linear-swap-ws",
            HtxSpot => "wss://api.huobi.pro/ws",
            CoinbaseSpot => "wss://advanced-trade-ws.coinbase.com",
        }
    }

    /// Extra request header for the connection. Without it Gate cuts fractional contract
    /// sizes to whole numbers, so most ETH trades arrive too small or as 0.
    pub fn header(self) -> Option<(&'static str, &'static str)> {
        (self == GateFutures).then_some(("X-Gate-Size-Decimal", "1"))
    }

    /// Messages to send after connecting.
    pub fn subscriptions(self, base: &str) -> Vec<String> {
        let pair = format!("{base}USDT");
        let lower = pair.to_lowercase();
        let okx = |channel: &str, id: &str| json!({ "channel": channel, "instId": id });
        let messages = match self {
            BinanceFutures => vec![
                json!({ "method": "SUBSCRIBE", "params": [format!("{lower}@aggTrade")], "id": 1 }),
            ],
            BinanceSpot => vec![
                json!({ "method": "SUBSCRIBE", "params": [format!("{lower}@trade")], "id": 1 }),
            ],
            BybitFutures | BybitSpot => {
                vec![json!({ "op": "subscribe", "args": [format!("publicTrade.{pair}")] })]
            }
            OkxFutures => {
                let (index, swap) = (format!("{base}-USDT"), format!("{base}-USDT-SWAP"));
                let mut args: Vec<Value> =
                    ["trades", "open-interest", "funding-rate", "mark-price"]
                        .map(|c| okx(c, &swap))
                        .into();
                args.push(okx("index-tickers", &index));
                vec![json!({ "op": "subscribe", "args": args })]
            }
            OkxSpot => {
                vec![json!({ "op": "subscribe", "args": [okx("trades", &format!("{base}-USDT"))] })]
            }
            Hyperliquid => vec![
                json!({ "method": "subscribe", "subscription": { "type": "trades", "coin": base } }),
            ],
            BitgetFutures | BitgetSpot => {
                let kind = if self == BitgetSpot {
                    "SPOT"
                } else {
                    "USDT-FUTURES"
                };
                vec![
                    json!({ "op": "subscribe", "args": [{ "instType": kind, "channel": "trade", "instId": pair }] }),
                ]
            }
            Deribit => {
                let channel = format!("trades.{base}-PERPETUAL.100ms");
                vec![
                    json!({ "jsonrpc": "2.0", "id": 1, "method": "public/subscribe", "params": { "channels": [channel] } }),
                ]
            }
            GateFutures | GateSpot => {
                let mut m = self.gate_message("trades");
                m["event"] = "subscribe".into();
                m["payload"] = json!([format!("{base}_USDT")]);
                vec![m]
            }
            KrakenFutures => {
                let coin = if base == "BTC" { "XBT" } else { base };
                vec![
                    json!({ "event": "subscribe", "feed": "trade", "product_ids": [format!("PF_{coin}USD")] }),
                    json!({ "event": "subscribe", "feed": "heartbeat" }),
                ]
            }
            KrakenSpot => {
                vec![
                    json!({ "method": "subscribe", "params": { "channel": "trade", "symbol": [format!("{base}/USD")], "snapshot": false } }),
                ]
            }
            HtxFutures => {
                vec![json!({ "sub": format!("market.{base}-USDT.trade.detail"), "id": "1" })]
            }
            HtxSpot => vec![json!({ "sub": format!("market.{lower}.trade.detail"), "id": "1" })],
            CoinbaseSpot => vec![
                json!({ "type": "subscribe", "product_ids": [format!("{base}-USD")], "channel": "market_trades" }),
                json!({ "type": "subscribe", "channel": "heartbeats" }),
            ],
        };
        messages.iter().map(Value::to_string).collect()
    }

    /// Application-level ping. None: a WebSocket ping frame does the job, or the
    /// exchange sends heartbeats itself.
    pub fn ping(self) -> Option<String> {
        let message = match self {
            OkxFutures | OkxSpot | BitgetFutures | BitgetSpot => return Some("ping".into()),
            BybitFutures | BybitSpot => json!({ "op": "ping" }),
            Hyperliquid | KrakenSpot => json!({ "method": "ping" }),
            Deribit => json!({ "jsonrpc": "2.0", "id": 2, "method": "public/test", "params": {} }),
            GateFutures | GateSpot => self.gate_message("ping"),
            _ => return None,
        };
        Some(message.to_string())
    }

    fn gate_message(self, channel: &str) -> Value {
        let market = if self == GateSpot { "spot" } else { "futures" };
        json!({ "time": crate::num::now_ms() / 1000, "channel": format!("{market}.{channel}") })
    }

    /// These venues send trade sizes in contracts; the URL gives the base units per contract.
    pub fn contract_url(self, base: &str) -> Option<String> {
        match self {
            OkxFutures => Some(format!(
                "https://www.okx.com/api/v5/public/instruments?instType=SWAP&instId={base}-USDT-SWAP"
            )),
            GateFutures => Some(format!(
                "https://api.gateio.ws/api/v4/futures/usdt/contracts/{base}_USDT"
            )),
            _ => None,
        }
    }

    pub fn contract_size(self, body: &Value) -> Option<f64> {
        let field = if self == OkxFutures {
            &body["data"][0]["ctVal"]
        } else {
            &body["quanto_multiplier"]
        };
        num(field).filter(|v| *v > 0.0)
    }

    /// Turns one message into events. An error means a trade could not be read.
    pub fn parse(self, m: &Value) -> Result<Vec<Event>, String> {
        let read = match self {
            BinanceFutures | BinanceSpot => binance(m),
            BybitFutures | BybitSpot => bybit(m),
            OkxFutures | OkxSpot => okx(m),
            Hyperliquid => hyperliquid(m),
            BitgetFutures | BitgetSpot => bitget(m),
            Deribit => deribit(m),
            GateFutures => gate_futures(m),
            GateSpot => gate_spot(m),
            KrakenFutures => kraken_futures(m),
            KrakenSpot => kraken_spot(m),
            HtxFutures | HtxSpot => htx(m, self),
            CoinbaseSpot => coinbase(m),
        };
        let valid = |e: &Event| !matches!(e, Event::Trade(t) if !(t.price > 0.0 && t.qty > 0.0));
        read.filter(|events| events.iter().all(valid))
            .ok_or_else(|| {
                let text: String = m.to_string().chars().take(200).collect();
                format!("unreadable message: {text}")
            })
    }
}

type Parsed = Option<Vec<Event>>;

/// A finite number sent either as a number or as a string.
fn num(v: &Value) -> Option<f64> {
    v.as_f64()
        .or_else(|| v.as_str()?.parse().ok())
        .filter(|x| x.is_finite())
}

fn positive(v: &Value) -> Option<f64> {
    num(v).filter(|x| *x > 0.0)
}

fn trade(time: &Value, price: &Value, qty: Option<f64>, buy: bool) -> Option<Event> {
    Some(Event::Trade(Trade {
        time: num(time)? as i64,
        price: num(price)?,
        qty: qty?,
        buy,
    }))
}

fn is_buy(side: &Value) -> Option<bool> {
    match side.as_str()? {
        "buy" | "Buy" | "BUY" | "B" => Some(true),
        "sell" | "Sell" | "SELL" | "A" => Some(false),
        _ => None,
    }
}

/// Every element of a trade array, or None if one is unreadable.
fn each(list: &Value, read: impl Fn(&Value) -> Option<Event>) -> Parsed {
    list.as_array()?.iter().map(read).collect()
}

fn rejected(reason: &Value) -> Parsed {
    Some(vec![Event::Rejected(
        reason
            .as_str()
            .map_or_else(|| reason.to_string(), String::from),
    )])
}

fn binance(m: &Value) -> Parsed {
    match m["e"].as_str() {
        // m: the buyer is the maker, so the aggressor sold.
        Some("aggTrade" | "trade") => Some(vec![trade(
            &m["T"],
            &m["p"],
            num(&m["q"]),
            !m["m"].as_bool()?,
        )?]),
        _ if m.get("error").is_some() => rejected(&m["error"]),
        _ if m.get("result").is_some() => Some(vec![Event::Subscribed]),
        _ => Some(vec![]),
    }
}

fn bybit(m: &Value) -> Parsed {
    if m["topic"].is_string() {
        return each(&m["data"], |t| {
            trade(&t["T"], &t["p"], num(&t["v"]), is_buy(&t["S"])?)
        });
    }
    match (m["op"].as_str(), m["success"].as_bool()) {
        (Some("subscribe"), Some(true)) => Some(vec![Event::Subscribed]),
        (Some("subscribe"), _) => rejected(&m["ret_msg"]),
        _ => Some(vec![]),
    }
}

fn okx(m: &Value) -> Parsed {
    let first = &m["data"][0];
    let derivatives = |d: Derivatives| Some(vec![Event::Derivatives(d)]);
    match m["event"].as_str() {
        Some("subscribe") => return Some(vec![Event::Subscribed]),
        Some("error") => return rejected(&m["msg"]),
        Some(_) => return Some(vec![]),
        None => {}
    }
    match m["arg"]["channel"].as_str() {
        Some("trades") => each(&m["data"], |t| {
            trade(&t["ts"], &t["px"], num(&t["sz"]), is_buy(&t["side"])?)
        }),
        Some("open-interest") => derivatives(Derivatives {
            open_interest: positive(&first["oiCcy"]),
            ..Default::default()
        }),
        Some("mark-price") => derivatives(Derivatives {
            mark: positive(&first["markPx"]),
            ..Default::default()
        }),
        Some("index-tickers") => derivatives(Derivatives {
            index: positive(&first["idxPx"]),
            ..Default::default()
        }),
        Some("funding-rate") => {
            let (next, after) = (
                positive(&first["fundingTime"]),
                positive(&first["nextFundingTime"]),
            );
            let interval = next
                .zip(after)
                .filter(|(n, a)| a > n)
                .map(|(n, a)| (a - n) / 3_600_000.0);
            let funding_rate = num(&first["fundingRate"]);
            derivatives(Derivatives {
                funding_rate,
                next_funding: next,
                funding_interval_h: interval,
                ..Default::default()
            })
        }
        _ => Some(vec![]),
    }
}

fn hyperliquid(m: &Value) -> Parsed {
    match m["channel"].as_str() {
        Some("trades") => each(&m["data"], |t| {
            trade(&t["time"], &t["px"], num(&t["sz"]), is_buy(&t["side"])?)
        }),
        Some("subscriptionResponse") => Some(vec![Event::Subscribed]),
        Some("error") => rejected(&m["data"]),
        _ => Some(vec![]),
    }
}

fn bitget(m: &Value) -> Parsed {
    match (m["event"].as_str(), m["action"].as_str()) {
        (Some("subscribe"), _) => Some(vec![Event::Subscribed]),
        (Some("error"), _) => rejected(&m["msg"]),
        // The first push repeats recent trades ("snapshot"); only new ones count.
        (_, Some("update")) => each(&m["data"], |t| {
            trade(&t["ts"], &t["price"], num(&t["size"]), is_buy(&t["side"])?)
        }),
        _ => Some(vec![]),
    }
}

fn deribit(m: &Value) -> Parsed {
    if m["method"] == "subscription" {
        // Inverse perpetual: amount is in USD.
        return each(&m["params"]["data"], |t| {
            trade(
                &t["timestamp"],
                &t["price"],
                Some(num(&t["amount"])? / num(&t["price"])?),
                is_buy(&t["direction"])?,
            )
        });
    }
    match (m.get("error"), m["result"].as_array()) {
        (Some(e), _) => rejected(&e["message"]),
        // Unknown channels are not an error: they are just missing from the reply.
        (_, Some(channels)) if channels.is_empty() => {
            Some(vec![Event::Rejected("no such channel".into())])
        }
        (_, Some(_)) => Some(vec![Event::Subscribed]),
        _ => Some(vec![]),
    }
}

fn gate(m: &Value, read_update: impl Fn(&Value) -> Parsed) -> Parsed {
    match m["event"].as_str() {
        Some("subscribe") if m["error"].is_object() => rejected(&m["error"]["message"]),
        Some("subscribe") => Some(vec![Event::Subscribed]),
        Some("update") => read_update(&m["result"]),
        _ => Some(vec![]),
    }
}

fn gate_futures(m: &Value) -> Parsed {
    // Signed contracts: positive is an aggressive buy.
    gate(m, |r| {
        each(r, |t| {
            num(&t["size"]).and_then(|size| {
                trade(
                    &t["create_time_ms"],
                    &t["price"],
                    Some(size.abs()),
                    size > 0.0,
                )
            })
        })
    })
}

fn gate_spot(m: &Value) -> Parsed {
    gate(m, |t| {
        Some(vec![trade(
            &t["create_time_ms"],
            &t["price"],
            num(&t["amount"]),
            is_buy(&t["side"])?,
        )?])
    })
}

fn kraken_futures(m: &Value) -> Parsed {
    match (m["event"].as_str(), m["feed"].as_str()) {
        (Some("subscribed"), Some("trade")) => Some(vec![Event::Subscribed]),
        (Some("error"), _) => rejected(&m["message"]),
        // "trade_snapshot" repeats recent trades; only new ones count.
        (None, Some("trade")) => Some(vec![trade(
            &m["time"],
            &m["price"],
            num(&m["qty"]),
            is_buy(&m["side"])?,
        )?]),
        _ => Some(vec![]),
    }
}

fn kraken_spot(m: &Value) -> Parsed {
    if m["channel"] == "trade" && m["type"] == "update" {
        return each(&m["data"], |t| {
            trade(
                &rfc3339(&t["timestamp"])?,
                &t["price"],
                num(&t["qty"]),
                is_buy(&t["side"])?,
            )
        });
    }
    match (m["method"].as_str(), m["success"].as_bool()) {
        (Some("subscribe"), Some(true)) => Some(vec![Event::Subscribed]),
        (Some("subscribe"), _) => rejected(&m["error"]),
        _ => Some(vec![]),
    }
}

fn htx(m: &Value, venue: Venue) -> Parsed {
    if let Some(id) = m.get("ping") {
        return Some(vec![Event::Reply(json!({ "pong": id }).to_string())]);
    }
    if m["ch"].is_string() {
        // On swaps "amount" is contracts and "quantity" is base units.
        let qty = if venue == HtxFutures {
            "quantity"
        } else {
            "amount"
        };
        return each(&m["tick"]["data"], |t| {
            trade(
                &t["ts"],
                &t["price"],
                num(&t[qty]),
                is_buy(&t["direction"])?,
            )
        });
    }
    match m["status"].as_str() {
        Some("ok") => Some(vec![Event::Subscribed]),
        Some("error") => rejected(&m["err-msg"]),
        _ => Some(vec![]),
    }
}

fn coinbase(m: &Value) -> Parsed {
    match m["channel"].as_str() {
        Some("market_trades") => {
            let mut out = vec![];
            for event in m["events"]
                .as_array()?
                .iter()
                .filter(|e| e["type"] != "snapshot")
            {
                out.extend(each(&event["trades"], |t| {
                    trade(
                        &rfc3339(&t["time"])?,
                        &t["price"],
                        num(&t["size"]),
                        is_buy(&t["side"])?,
                    )
                })?);
            }
            Some(out)
        }
        Some("subscriptions") => Some(vec![Event::Subscribed]),
        _ if m["type"] == "error" => rejected(&m["message"]),
        _ => Some(vec![]),
    }
}

fn rfc3339(v: &Value) -> Option<Value> {
    Some(
        DateTime::parse_from_rfc3339(v.as_str()?)
            .ok()?
            .timestamp_millis()
            .into(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Messages recorded from the live exchanges on 2026-12-22.
    #[test]
    fn reads_every_venue() {
        let t = |time, price, qty, buy| Trade {
            time,
            price,
            qty,
            buy,
        };
        let cases = [
            (
                BinanceFutures,
                r#"{"e":"aggTrade","E":1797907323450,"a":3644070893,"s":"BTCUSDT","p":"45568.80","q":"0.002","nq":"0.002","T":1797907323398,"m":false}"#,
                t(1797907323398, 45568.8, 0.002, true),
            ),
            (
                BinanceSpot,
                r#"{"e":"trade","E":1797907323655,"s":"BTCUSDT","t":7062125002,"p":"45584.61000000","q":"0.00011000","T":1797907323655,"m":true,"M":true}"#,
                t(1797907323655, 45584.61, 0.00011, false),
            ),
            (
                BybitFutures,
                r#"{"topic":"publicTrade.BTCUSDT","type":"snapshot","ts":1797907323494,"data":[{"T":1797907323493,"s":"BTCUSDT","S":"Sell","v":"0.007","p":"45569.30"}]}"#,
                t(1797907323493, 45569.3, 0.007, false),
            ),
            (
                OkxFutures,
                r#"{"arg":{"channel":"trades","instId":"BTC-USDT-SWAP"},"data":[{"instId":"BTC-USDT-SWAP","tradeId":"3332954761","px":"45566.4","sz":"1.98","side":"sell","ts":"1797907323478","count":"2"}]}"#,
                t(1797907323478, 45566.4, 1.98, false),
            ),
            (
                Hyperliquid,
                r#"{"channel":"trades","data":[{"coin":"BTC","side":"A","px":"45584.0","sz":"0.00022","time":1797907323332,"tid":588943284827158}]}"#,
                t(1797907323332, 45584.0, 0.00022, false),
            ),
            (
                BitgetFutures,
                r#"{"action":"update","arg":{"instType":"USDT-FUTURES","channel":"trade","instId":"BTCUSDT"},"data":[{"ts":"1797907323686","price":"45565.1","size":"0.0033","side":"buy","tradeId":"1"}],"ts":1797907323687}"#,
                t(1797907323686, 45565.1, 0.0033, true),
            ),
            (
                Deribit,
                r#"{"jsonrpc":"2.0","method":"subscription","params":{"channel":"trades.BTC-PERPETUAL.100ms","data":[{"timestamp":1797907324577,"price":45562.5,"direction":"buy","amount":2.0e3}]}}"#,
                t(1797907324577, 45562.5, 2000.0 / 45562.5, true),
            ),
            (
                GateFutures,
                r#"{"time":1797907323,"channel":"futures.trades","event":"update","result":[{"id":951355906,"size":"-219.5","create_time":1797907323,"create_time_ms":1797907323687,"price":"45560.4","contract":"BTC_USDT"}]}"#,
                t(1797907323687, 45560.4, 219.5, false),
            ),
            (
                GateSpot,
                r#"{"time":1797907323,"channel":"spot.trades","event":"update","result":{"id":243716285,"create_time_ms":"1797907323807.471000","side":"buy","amount":"0.0048","price":"45587.8"}}"#,
                t(1797907323807, 45587.8, 0.0048, true),
            ),
            (
                KrakenFutures,
                r#"{"product_id":"PF_XBTUSD","feed":"trade","uid":"1d2c","side":"buy","type":"fill","time":1797907324824,"qty":0.0004,"price":45551.0,"seq":861039}"#,
                t(1797907324824, 45551.0, 0.0004, true),
            ),
            (
                KrakenSpot,
                r#"{"channel":"trade","type":"update","data":[{"symbol":"BTC/USD","side":"buy","price":45538.0,"qty":0.00006000,"trade_id":122859454,"timestamp":"2026-12-22T02:42:04.821199Z"}]}"#,
                t(1797907324821, 45538.0, 0.00006, true),
            ),
            (
                HtxFutures,
                r#"{"ch":"market.BTC-USDT.trade.detail","ts":1797907324695,"tick":{"id":1,"ts":1797907324694,"data":[{"amount":22,"quantity":0.022,"ts":1797907324694,"id":1001383963938020000,"price":45572.2,"direction":"buy"}]}}"#,
                t(1797907324694, 45572.2, 0.022, true),
            ),
            (
                HtxSpot,
                r#"{"ch":"market.btcusdt.trade.detail","ts":1797907324753,"tick":{"id":1,"ts":1797907324751,"data":[{"id":1967995106241759008879089546,"ts":1797907324751,"tradeId":103671663061,"amount":0.012283,"price":45599.0,"direction":"buy"}]}}"#,
                t(1797907324751, 45599.0, 0.012283, true),
            ),
            (
                CoinbaseSpot,
                r#"{"channel":"market_trades","events":[{"type":"update","trades":[{"product_id":"BTC-USD","trade_id":"1196946301","price":"45543.69","size":"0.00022506","time":"2026-12-22T02:42:04.603807Z","side":"SELL"}]}]}"#,
                t(1797907324603, 45543.69, 0.00022506, false),
            ),
        ];
        for (venue, text, expected) in cases {
            let message =
                serde_json::from_str(text).unwrap_or_else(|e| panic!("{}: {e}", venue.id()));
            assert_eq!(
                venue.parse(&message),
                Ok(vec![Event::Trade(expected)]),
                "{}",
                venue.id()
            );
        }
    }

    #[test]
    fn skips_replayed_trades_and_flags_unreadable_ones() {
        let replay = json!({ "action": "snapshot", "arg": { "channel": "trade" }, "data": [{ "ts": "1", "price": "1", "size": "1", "side": "buy" }] });
        assert_eq!(BitgetSpot.parse(&replay), Ok(vec![]));
        let replay = json!({ "channel": "market_trades", "events": [{ "type": "snapshot", "trades": [{}] }] });
        assert_eq!(CoinbaseSpot.parse(&replay), Ok(vec![]));
        assert!(BybitSpot.parse(&json!({ "topic": "publicTrade.X", "data": [{ "T": 1, "p": "x", "v": "1", "S": "Buy" }] })).is_err());
        assert!(
            BinanceSpot
                .parse(&json!({ "e": "trade", "T": 1, "p": "0", "q": "1", "m": true }))
                .is_err()
        );
    }

    #[test]
    fn reads_okx_derivatives_and_contract_sizes() {
        let funding = json!({ "arg": { "channel": "funding-rate" }, "data": [{ "fundingRate": "-0.00002", "fundingTime": "1797926400000", "nextFundingTime": "1797955200000" }] });
        let expected = Derivatives {
            funding_rate: Some(-0.00002),
            funding_interval_h: Some(8.0),
            next_funding: Some(1797926400000.0),
            ..Default::default()
        };
        assert_eq!(
            OkxFutures.parse(&funding),
            Ok(vec![Event::Derivatives(expected)])
        );
        assert_eq!(
            OkxFutures.contract_size(&json!({ "data": [{ "ctVal": "0.01" }] })),
            Some(0.01)
        );
        assert_eq!(
            GateFutures.contract_size(&json!({ "quanto_multiplier": "0.0001" })),
            Some(0.0001)
        );
        assert_eq!(
            GateFutures.contract_size(&json!({ "quanto_multiplier": "0" })),
            None
        );
        assert_eq!(
            OkxFutures.contract_size(&json!({ "code": "50011", "data": [] })),
            None
        );
    }
}
