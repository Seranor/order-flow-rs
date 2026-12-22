//! One exchange connection: connect, subscribe, keep alive, reconnect.

use super::engine::Trade;
use super::market::{Market, Status};
use super::venue::{Event, Venue};
use flate2::read::GzDecoder;
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use std::io::Read;
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::time::{Instant, MissedTickBehavior, interval, sleep, timeout};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::{Bytes, Message};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const PING_EVERY: Duration = if cfg!(test) {
    Duration::from_millis(100)
} else {
    Duration::from_secs(10)
};
/// Every venue answers pings or sends heartbeats, so this much silence means a dead socket.
const DEAD_AFTER: Duration = if cfg!(test) {
    Duration::from_millis(500)
} else {
    Duration::from_secs(25)
};
/// Pings still work but no trade arrives: the subscription was probably lost.
const NO_TRADES_AFTER: Duration = Duration::from_secs(300);
const RETRY_MIN: Duration = if cfg!(test) {
    Duration::from_millis(50)
} else {
    Duration::from_secs(1)
};
const RETRY_MAX: Duration = Duration::from_secs(30);
/// An exchange that changes its format would otherwise log every message.
const LOG_UNREADABLE_EVERY: Duration = Duration::from_secs(60);

/// Runs forever.
pub async fn run(market: Arc<Market>, venue: Venue, http: reqwest::Client) {
    let contract_url = venue.contract_url(market.base);
    run_at(market, venue, venue.url().into(), contract_url, http).await;
}

async fn run_at(
    market: Arc<Market>,
    venue: Venue,
    url: String,
    contract_url: Option<String>,
    http: reqwest::Client,
) {
    let name = format!("{} {}", venue.id(), market.base);
    let contract = Arc::new(OnceLock::new());
    match contract_url {
        Some(url) => {
            tokio::spawn(load_contract_size(
                venue,
                url,
                http,
                contract.clone(),
                name.clone(),
            ));
        }
        None => {
            let _ = contract.set(1.0);
        }
    }
    let mut feed = Feed {
        market,
        venue,
        url,
        contract,
        newest: 0,
        replayed_until: 0,
        logged_unreadable: None,
    };
    let mut retry = RETRY_MIN;
    loop {
        feed.market.set_status(venue, Status::Connecting, None);
        let before = feed.newest;
        let reason = feed.connect().await;
        if feed.newest > before {
            retry = RETRY_MIN;
        }
        eprintln!(
            "[order-flow-rs] {name}: {reason}; reconnecting in {}s",
            retry.as_secs()
        );
        feed.market.set_status(venue, Status::Error, Some(reason));
        sleep(retry).await;
        retry = (retry * 2).min(RETRY_MAX);
    }
}

/// Retries until it succeeds. Until then the venue's trades are dropped: counting
/// contracts as coins would inflate its volume 100× (OKX) or 10,000× (Gate).
async fn load_contract_size(
    venue: Venue,
    url: String,
    http: reqwest::Client,
    size: Arc<OnceLock<f64>>,
    name: String,
) {
    let mut retry = RETRY_MIN;
    loop {
        let body = async {
            http.get(&url)
                .send()
                .await?
                .error_for_status()?
                .json::<Value>()
                .await
        };
        let reason = match body.await {
            Ok(body) => match venue.contract_size(&body) {
                Some(value) => {
                    let _ = size.set(value);
                    return;
                }
                None => "no contract size in the response".to_string(),
            },
            Err(e) => e.to_string(),
        };
        eprintln!(
            "[order-flow-rs] {name}: contract size: {reason}; retrying in {}s",
            retry.as_secs()
        );
        sleep(retry).await;
        retry = (retry * 2).min(RETRY_MAX);
    }
}

struct Feed {
    market: Arc<Market>,
    venue: Venue,
    url: String,
    /// Base units per contract; empty until loaded.
    contract: Arc<OnceLock<f64>>,
    /// Exchange time of the newest trade received.
    newest: i64,
    /// Trades up to here were already counted before a reconnect.
    replayed_until: i64,
    logged_unreadable: Option<Instant>,
}

impl Feed {
    /// Returns why the connection ended.
    async fn connect(&mut self) -> String {
        let mut request = match self.url.as_str().into_client_request() {
            Ok(request) => request,
            Err(e) => return format!("bad address: {e}"),
        };
        if let Some((name, value)) = self.venue.header() {
            request
                .headers_mut()
                .insert(name, HeaderValue::from_static(value));
        }
        let (mut tx, mut rx) = match timeout(CONNECT_TIMEOUT, connect_async(request)).await {
            Ok(Ok((socket, _))) => socket.split(),
            Ok(Err(e)) => return format!("connect failed: {}", brief(&e)),
            Err(_) => return "connect timed out".into(),
        };
        self.replayed_until = self.newest;
        for text in self.venue.subscriptions(self.market.base) {
            if let Err(e) = tx.send(Message::text(text)).await {
                return format!("subscribe failed: {e}");
            }
        }
        let mut ping = interval(PING_EVERY);
        ping.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let (mut last_frame, mut last_trade) = (Instant::now(), Instant::now());
        loop {
            let reply = tokio::select! {
                _ = ping.tick() => {
                    if last_frame.elapsed() > DEAD_AFTER {
                        return "connection went silent".into();
                    }
                    if last_trade.elapsed() > NO_TRADES_AFTER {
                        return format!("no trades for {}s", NO_TRADES_AFTER.as_secs());
                    }
                    Some(self.venue.ping().map_or(Message::Ping(Bytes::new()), Message::text))
                }
                frame = rx.next() => {
                    last_frame = Instant::now();
                    let text = match frame {
                        Some(Ok(Message::Text(text))) => text.to_string(),
                        Some(Ok(Message::Binary(data))) => match gunzip(&data) {
                            Ok(text) => text,
                            Err(e) => return format!("bad compressed message: {e}"),
                        },
                        Some(Ok(Message::Close(_))) | None => return "closed by the exchange".into(),
                        Some(Ok(_)) => continue,
                        Some(Err(e)) => return format!("connection lost: {}", brief(&e)),
                    };
                    let before = self.newest;
                    let reply = self.on_message(&text);
                    if self.newest > before {
                        last_trade = Instant::now();
                    }
                    reply.map(Message::text)
                }
            };
            if let Some(message) = reply
                && let Err(e) = tx.send(message).await
            {
                return format!("send failed: {e}");
            }
        }
    }

    /// Applies one message; returns a reply to send, if any.
    fn on_message(&mut self, text: &str) -> Option<String> {
        if text == "pong" {
            return None;
        }
        let parsed = serde_json::from_str(text)
            .map_err(|e| format!("invalid JSON: {e}"))
            .and_then(|m| self.venue.parse(&m));
        let events = match parsed {
            Ok(events) => events,
            Err(reason) => {
                if self
                    .logged_unreadable
                    .is_none_or(|t| t.elapsed() > LOG_UNREADABLE_EVERY)
                {
                    eprintln!(
                        "[order-flow-rs] {} {}: {reason}",
                        self.venue.id(),
                        self.market.base
                    );
                    self.logged_unreadable = Some(Instant::now());
                }
                self.market
                    .set_status(self.venue, Status::Error, Some(reason));
                return None;
            }
        };
        let mut reply = None;
        let mut trades: Vec<Trade> = Vec::new();
        for event in events {
            match event {
                Event::Trade(t) => trades.push(t),
                Event::Derivatives(d) => self.market.on_derivatives(d),
                Event::Reply(text) => reply = Some(text),
                Event::Subscribed => self.set_live(),
                Event::Rejected(reason) => {
                    eprintln!(
                        "[order-flow-rs] {} {}: subscription rejected: {reason}",
                        self.venue.id(),
                        self.market.base
                    );
                    self.market.set_status(
                        self.venue,
                        Status::Error,
                        Some(format!("subscription rejected: {reason}")),
                    );
                }
            }
        }
        if !trades.is_empty() {
            self.on_trades(trades);
        }
        reply
    }

    fn on_trades(&mut self, mut trades: Vec<Trade>) {
        // Hyperliquid opens every subscription by repeating its latest trades.
        if self.venue == Venue::Hyperliquid {
            trades.retain(|t| t.time > self.replayed_until);
        }
        self.newest = trades.iter().map(|t| t.time).fold(self.newest, i64::max);
        self.set_live();
        if let Some(size) = self.contract.get() {
            for t in &mut trades {
                t.qty *= size;
            }
            self.market.on_trades(self.venue, &trades);
        }
    }

    fn set_live(&self) {
        if self.contract.get().is_some() {
            self.market.set_status(self.venue, Status::Live, None);
        } else {
            self.market.set_status(
                self.venue,
                Status::Error,
                Some("contract size not loaded yet; trades are not counted".into()),
            );
        }
    }
}

/// rustls ends its messages with a link to its manual.
fn brief(e: &impl std::fmt::Display) -> String {
    let text = e.to_string();
    text.split(": https://").next().unwrap_or(&text).to_string()
}

fn gunzip(data: &[u8]) -> std::io::Result<String> {
    let mut text = String::new();
    GzDecoder::new(data).read_to_string(&mut text)?;
    Ok(text)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::StatusCode;
    use serde_json::json;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::net::{TcpListener, TcpStream};
    use tokio_tungstenite::{WebSocketStream, accept_async};

    async fn listen() -> (TcpListener, String) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        (listener, address)
    }

    async fn accept(listener: &TcpListener) -> WebSocketStream<TcpStream> {
        accept_async(listener.accept().await.unwrap().0)
            .await
            .unwrap()
    }

    fn http() -> reqwest::Client {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        reqwest::Client::new()
    }

    fn session(market: &Market) -> Value {
        market.snapshot_json()["session"].clone()
    }

    /// The connection entry for a venue.
    fn connection(market: &Market, venue: Venue) -> Value {
        let snapshot = market.snapshot_json();
        snapshot["connections"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["venue"] == venue.id())
            .unwrap()
            .clone()
    }

    async fn until(what: &str, check: impl Fn() -> bool) {
        for _ in 0..400 {
            if check() {
                return;
            }
            sleep(Duration::from_millis(10)).await;
        }
        panic!("timed out waiting for: {what}");
    }

    #[tokio::test]
    async fn reconnects_after_close_and_silence_without_double_counting() {
        let (listener, address) = listen().await;
        let market = Arc::new(Market::new("BTC", false));
        tokio::spawn(run_at(
            market.clone(),
            Venue::Hyperliquid,
            format!("ws://{address}"),
            None,
            http(),
        ));
        let trades = |times: &[i64]| {
            let list: Vec<Value> = times
                .iter()
                .map(|t| json!({ "side": "B", "px": "100", "sz": "1", "time": t }))
                .collect();
            Message::text(json!({ "channel": "trades", "data": list }).to_string())
        };

        let mut first = accept(&listener).await;
        assert!(
            first
                .next()
                .await
                .unwrap()
                .unwrap()
                .to_text()
                .unwrap()
                .contains("subscribe")
        );
        first.send(trades(&[100, 101])).await.unwrap();
        until("first trades", || session(&market)["trades"] == 2).await;
        first.close(None).await.unwrap();

        // Repeats 100 and 101, then never answers a ping.
        let mut second = accept(&listener).await;
        second.send(trades(&[100, 101, 102])).await.unwrap();
        until("only the new trade", || session(&market)["trades"] == 3).await;

        let mut third = accept(&listener).await;
        third.send(trades(&[102, 103])).await.unwrap();
        until("trades after silence", || session(&market)["trades"] == 4).await;
        assert_eq!(connection(&market, Venue::Hyperliquid)["status"], "live");
    }

    #[tokio::test]
    async fn counts_nothing_until_the_contract_size_is_known() {
        let (rest, rest_address) = listen().await;
        let requests = Arc::new(AtomicUsize::new(0));
        let ready = Arc::new(tokio::sync::Notify::new());
        let (seen, gate) = (requests.clone(), ready.clone());
        let handler = move || async move {
            if seen.fetch_add(1, Ordering::SeqCst) < 2 {
                return (StatusCode::BAD_GATEWAY, String::new());
            }
            gate.notified().await;
            (
                StatusCode::OK,
                json!({ "quanto_multiplier": "0.5" }).to_string(),
            )
        };
        let router = axum::Router::new().route("/", axum::routing::get(handler));
        tokio::spawn(async move { axum::serve(rest, router).await });

        let (listener, address) = listen().await;
        let market = Arc::new(Market::new("BTC", false));
        let contract_url = Some(format!("http://{rest_address}/"));
        tokio::spawn(run_at(
            market.clone(),
            Venue::GateFutures,
            format!("ws://{address}"),
            contract_url,
            http(),
        ));
        let mut socket = accept(&listener).await;
        let update = json!({ "event": "update", "result": [{ "size": "-4", "price": "100", "create_time_ms": 100 }] });
        socket
            .send(Message::text(update.to_string()))
            .await
            .unwrap();

        until("a visible error", || {
            connection(&market, Venue::GateFutures)["status"] == "error"
        })
        .await;
        until("two failures and a retry", || {
            requests.load(Ordering::SeqCst) == 3
        })
        .await;
        assert_eq!(session(&market), Value::Null);

        ready.notify_one();
        for _ in 0..200 {
            socket
                .send(Message::text(update.to_string()))
                .await
                .unwrap();
            sleep(Duration::from_millis(10)).await;
        }
        // 4 contracts of 0.5: no trade was ever counted as 4.
        assert_eq!(session(&market)["max_trade"], 2);
        assert_eq!(connection(&market, Venue::GateFutures)["status"], "live");
    }
}
