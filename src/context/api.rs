//! Read-only HTTP API for the trading system, authenticated by API key.

use super::store::{Row, Store, parse_time, time_text};
use crate::flow::market::resolve;
use crate::num::now_ms;
use aws_lc_rs::constant_time::verify_slices_are_equal;
use aws_lc_rs::digest::{SHA256, digest};
use axum::Router;
use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// Two missed snapshots.
const HEALTHY_MS: i64 = 600_000;
const DEFAULT_HISTORY_MS: i64 = 2 * 3_600_000;

pub struct Api {
    pub store: Arc<Store>,
    /// Lines of "<label> <SHA-256 of the key in hex>". Read on every request, so removing
    /// a line revokes its key at once.
    pub keys: PathBuf,
}

pub fn router(api: Arc<Api>) -> Router {
    let locked = Router::new()
        .route("/orderflow/v1/context", get(context))
        .route("/orderflow/v1/snapshots", get(snapshots))
        .route("/orderflow/v1/health", get(health))
        .layer(middleware::from_fn_with_state(api.clone(), require_key));
    let open = Router::new().route(
        "/healthz",
        get(async || {
            reply(
                StatusCode::OK,
                &json!({ "ok": true, "service": "orderflow-api" }),
            )
        }),
    );
    locked.merge(open).with_state(api)
}

type Args = Query<HashMap<String, String>>;
type Reply = Result<Response, Response>;

fn reply(status: StatusCode, body: &Value) -> Response {
    let headers = [
        (header::CONTENT_TYPE, "application/json; charset=utf-8"),
        (header::CACHE_CONTROL, "no-store"),
    ];
    (status, headers, body.to_string()).into_response()
}

fn bad_request(message: &str) -> Response {
    reply(StatusCode::BAD_REQUEST, &json!({ "error": message }))
}

fn database_error(e: rusqlite::Error) -> Response {
    eprintln!("[order-flow-rs] database: {e}");
    reply(
        StatusCode::INTERNAL_SERVER_ERROR,
        &json!({ "error": "database unavailable" }),
    )
}

async fn require_key(
    State(api): State<Arc<Api>>,
    headers: HeaderMap,
    request: axum::extract::Request,
    next: Next,
) -> Response {
    let text = |name: &str| {
        headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
    };
    let key = text("x-api-key").or_else(|| text("authorization")?.strip_prefix("Bearer "));
    if key.is_some_and(|key| known(key, &api.keys)) {
        next.run(request).await
    } else {
        reply(
            StatusCode::UNAUTHORIZED,
            &json!({ "error": "missing or invalid API key" }),
        )
    }
}

fn known(key: &str, file: &Path) -> bool {
    let hash: String = digest(&SHA256, key.as_bytes())
        .as_ref()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    let lines = std::fs::read_to_string(file).unwrap_or_else(|e| {
        eprintln!("[order-flow-rs] cannot read {}: {e}", file.display());
        String::new()
    });
    let matches = |line: &str| {
        let expected = line
            .split_whitespace()
            .nth(1)
            .unwrap_or_default()
            .to_lowercase();
        verify_slices_are_equal(expected.as_bytes(), hash.as_bytes()).is_ok()
    };
    lines.lines().any(matches)
}

fn base(args: &HashMap<String, String>) -> Result<&'static str, Response> {
    resolve(args.get("symbol").map_or("ETHUSDT", String::as_str)).map_err(|e| bad_request(&e))
}

async fn context(State(api): State<Arc<Api>>, Query(args): Args) -> Reply {
    let found = super::latest(&api.store, base(&args)?).map_err(database_error)?;
    let missing = || {
        reply(
            StatusCode::SERVICE_UNAVAILABLE,
            &json!({ "error": "no snapshot in the last 4 hours" }),
        )
    };
    found.map(|c| reply(StatusCode::OK, &c)).ok_or_else(missing)
}

async fn snapshots(State(api): State<Arc<Api>>, Query(args): Args) -> Reply {
    let base = base(&args)?;
    let since = match args.get("since") {
        Some(text) => parse_time(text)
            .ok_or_else(|| bad_request("since must look like 2026-12-22T00:00:00Z"))?,
        None => now_ms() - DEFAULT_HISTORY_MS,
    };
    let limit = match args.get("limit") {
        Some(text) => text
            .parse::<usize>()
            .map_err(|_| bad_request("limit must be a number"))?
            .min(2000),
        None => 500,
    };
    let market = args.get("market").map(String::as_str);
    if market.is_some_and(|m| m != "spot" && m != "perp") {
        return Err(bad_request("market must be spot or perp"));
    }
    let mut rows = api.store.since(base, since).map_err(database_error)?;
    rows.retain(|r| market.is_none_or(|m| r.market == m));
    let rows: Vec<Value> = rows[rows.len().saturating_sub(limit)..]
        .iter()
        .map(row_json)
        .collect();
    Ok(reply(
        StatusCode::OK,
        &json!({ "symbol": base, "count": rows.len(), "rows": rows }),
    ))
}

fn row_json(r: &Row) -> Value {
    json!({
        "slot": time_text(r.slot), "symbol": r.symbol, "market": r.market, "tf_min": 5, "captured_at": r.captured_at,
        "price": r.price, "delta_5m": r.delta, "volume_5m": r.volume, "buy_pct": r.buy_pct, "session_cvd": r.session_cvd,
        "vwap": r.vwap, "covered_s": r.covered_s, "stream_age_s": r.stream_age_s, "oi_usd": r.oi_usd,
        "funding_pct": r.funding_pct, "liq_above_price": r.liq_above_price, "liq_above_usd": r.liq_above_usd,
        "liq_below_price": r.liq_below_price, "liq_below_usd": r.liq_below_usd,
    })
}

async fn health(State(api): State<Arc<Api>>) -> Reply {
    let last = api.store.last_capture().map_err(database_error)?;
    let age = last.as_deref().and_then(parse_time).map(|t| now_ms() - t);
    let body = json!({ "ok": age.is_some_and(|a| a < HEALTHY_MS), "last_capture": last, "age_s": age.map(|a| a as f64 / 1000.0) });
    Ok(reply(StatusCode::OK, &body))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A server with key "secret" and one fresh snapshot; returns its address.
    async fn serve(name: &str) -> String {
        let dir = std::env::temp_dir().join(format!("order-flow-rs-{}-{name}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let keys = dir.join("keys.sha256");
        std::fs::write(
            &keys,
            "# label hash\ndesk 2BB80D537B1DA3E38BD30361AA855686BDE0EACD7162FEF6A25FE97BF527A25B\n",
        )
        .unwrap();
        let store = Store::open(&dir.join("test.db")).unwrap();
        let now = now_ms();
        let row = Row {
            slot: now / 300_000 * 300_000,
            captured_at: time_text(now),
            ..Row::sample()
        };
        store.save(&[row], &[]).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            axum::serve(
                listener,
                router(Arc::new(Api {
                    store: Arc::new(store),
                    keys,
                })),
            )
            .await
        });
        address
    }

    async fn get(url: String, header: Option<(&str, &str)>) -> (u16, Value) {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let request = reqwest::Client::new().get(url);
        let request = header.into_iter().fold(request, |r, (k, v)| r.header(k, v));
        let response = request.send().await.unwrap();
        (response.status().as_u16(), response.json().await.unwrap())
    }

    #[tokio::test]
    async fn needs_a_known_key() {
        let url = serve("keys").await;
        let context = || format!("{url}/orderflow/v1/context?symbol=BTCUSDT");
        assert_eq!(get(context(), None).await.0, 401);
        assert_eq!(get(context(), Some(("x-api-key", "wrong"))).await.0, 401);
        assert_eq!(get(context(), Some(("x-api-key", ""))).await.0, 401);
        assert_eq!(
            get(context(), Some(("authorization", "Bearer secret")))
                .await
                .0,
            200
        );
        let (status, body) = get(context(), Some(("x-api-key", "secret"))).await;
        assert_eq!(
            (status, &body["symbol"], &body["spot"]["w5m"]["minutes"]),
            (200, &json!("BTCUSDT"), &json!(5))
        );
        assert_eq!(get(format!("{url}/healthz"), None).await.0, 200);
    }

    #[tokio::test]
    async fn answers_and_rejects_bad_arguments() {
        let url = serve("args").await;
        let ask = async |path: &str| {
            get(
                format!("{url}/orderflow/v1/{path}"),
                Some(("x-api-key", "secret")),
            )
            .await
        };
        assert_eq!(ask("context").await.0, 503); // ETH, the default, has no snapshot
        assert_eq!(ask("context?symbol=SOL").await.0, 400);
        assert_eq!(ask("snapshots?symbol=BTC&market=perp").await.1["count"], 0);
        assert_eq!(
            ask("snapshots?symbol=BTC&market=spot").await.1["rows"][0]["delta_5m"],
            1.0
        );
        for bad in ["market=x", "since=yesterday", "limit=x"] {
            assert_eq!(ask(&format!("snapshots?{bad}")).await.0, 400, "{bad}");
        }
        assert_eq!(ask("health").await.1["ok"], true);
    }
}
