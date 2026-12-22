//! order-flow-rs: live BTC and ETH order flow. `flow` is a port of order-flow-mcp,
//! served as Streamable HTTP MCP at /mcp; `context` turns it into the five-minute
//! context a trading system reads, served at /orderflow/v1.

mod context;
mod flow;
mod num;

use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use context::{api, recorder, store::Store};
use flow::liquidation::Levels;
use flow::market::{BASES, Hub};
use flow::mcp::Tools;
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

const HELP: &str =
    "order-flow-rs [--http] [--host 127.0.0.1] [--port 3333] [--watch BTC,ETH] [--token SECRET]

  --http     Accepted for compatibility; HTTP is the only transport
  --host     Bind address (env ORDERFLOW_HOST)
  --port     Port (env PORT or ORDERFLOW_PORT)
  --watch    Perpetual markets to stream from startup, or \"none\" (env ORDERFLOW_WATCH)
  --token    Require \"Authorization: Bearer SECRET\" on /mcp (env ORDERFLOW_HTTP_TOKEN)
  --db       Record a snapshot of every market each five minutes in this SQLite file and serve
             /orderflow/v1/{context,snapshots,health} (env ORDERFLOW_DB)
  --keys     API keys for /orderflow/v1, one \"label SHA-256\" per line (env ORDERFLOW_KEYS)";

struct Options {
    host: String,
    port: u16,
    watch: String,
    token: Option<String>,
    db: Option<PathBuf>,
    keys: Option<PathBuf>,
}

impl Options {
    fn read() -> Result<Options, String> {
        let env = |name: &str| std::env::var(name).ok().filter(|v| !v.is_empty());
        let port = |v: String| v.parse::<u16>().map_err(|_| format!("invalid port {v}"));
        let mut o = Options {
            host: env("ORDERFLOW_HOST").unwrap_or("127.0.0.1".into()),
            port: env("PORT")
                .or(env("ORDERFLOW_PORT"))
                .map_or(Ok(3333), port)?,
            watch: env("ORDERFLOW_WATCH").unwrap_or("BTC,ETH".into()),
            token: env("ORDERFLOW_HTTP_TOKEN"),
            db: env("ORDERFLOW_DB").map(PathBuf::from),
            keys: env("ORDERFLOW_KEYS").map(PathBuf::from),
        };
        let mut args = std::env::args().skip(1);
        while let Some(arg) = args.next() {
            let mut value = || args.next().ok_or(format!("{arg} needs a value"));
            match arg.as_str() {
                "--http" => {}
                "--host" => o.host = value()?,
                "--port" => o.port = port(value()?)?,
                "--watch" => o.watch = value()?,
                "--token" => o.token = Some(value()?),
                "--db" => o.db = Some(value()?.into()),
                "--keys" => o.keys = Some(value()?.into()),
                "--help" | "-h" => {
                    println!("{HELP}");
                    std::process::exit(0);
                }
                _ => return Err(format!("unknown option {arg}\n\n{HELP}")),
            }
        }
        Ok(o)
    }
}

struct App {
    tools: Tools,
    token: Option<String>,
}

#[tokio::main]
async fn main() {
    if let Err(e) = serve().await {
        eprintln!("[order-flow-rs] {e}");
        std::process::exit(1);
    }
}

async fn serve() -> Result<(), String> {
    let options = Options::read()?;
    let http = http_client()?;
    let hub = Arc::new(Hub::new(http.clone()));
    let levels = Arc::new(Levels::new(http));
    for symbol in options
        .watch
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty() && *s != "none")
    {
        if let Err(e) = hub.open(symbol, None) {
            eprintln!("[order-flow-rs] cannot watch {symbol}: {e}");
        }
    }
    let context = match (options.db, options.keys) {
        (Some(db), Some(keys)) => Some(start_context(&hub, &levels, &db, keys)?),
        (None, None) => None,
        _ => return Err("--db and --keys go together".into()),
    };
    let app = Arc::new(App {
        tools: Tools { hub, levels },
        token: options.token,
    });
    let router = Router::new()
        .route("/health", get(health))
        .route("/mcp", post(rpc))
        .with_state(app);
    let router = context.into_iter().fold(router, Router::merge);
    let address = format!("{}:{}", options.host, options.port);
    let listener = tokio::net::TcpListener::bind(&address)
        .await
        .map_err(|e| format!("cannot listen on {address}: {e}"))?;
    eprintln!(
        "[order-flow-rs] {} listening on http://{address}",
        env!("CARGO_PKG_VERSION")
    );
    tokio::select! {
        result = axum::serve(listener, router) => result.map_err(|e| e.to_string()),
        () = shutdown() => Ok(()),
    }
}

/// Starts every market and the recorder; returns the routes that serve the result.
fn start_context(
    hub: &Arc<Hub>,
    levels: &Arc<Levels>,
    db: &Path,
    keys: PathBuf,
) -> Result<Router, String> {
    std::fs::read_to_string(&keys).map_err(|e| format!("cannot read {}: {e}", keys.display()))?;
    let store =
        Arc::new(Store::open(db).map_err(|e| format!("cannot open {}: {e}", db.display()))?);
    for base in BASES {
        for kind in ["perp", "spot"] {
            hub.open(base, Some(kind))?;
        }
    }
    tokio::spawn(recorder::run(hub.clone(), levels.clone(), store.clone()));
    Ok(api::router(Arc::new(api::Api { store, keys })))
}

/// Certificates come from the binary, so it runs in images without a CA bundle.
fn http_client() -> Result<reqwest::Client, String> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    // The WebSocket connections pick up the process-wide default.
    provider
        .as_ref()
        .clone()
        .install_default()
        .map_err(|_| "TLS provider already installed")?;
    let roots = rustls::RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    };
    let tls = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| e.to_string())?
        .with_root_certificates(roots)
        .with_no_client_auth();
    let client = reqwest::Client::builder()
        .tls_backend_preconfigured(tls)
        .timeout(Duration::from_secs(10));
    client.build().map_err(|e| e.to_string())
}

async fn shutdown() {
    use tokio::signal::unix::{SignalKind, signal};
    let mut terminate = signal(SignalKind::terminate()).expect("SIGTERM handler");
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = terminate.recv() => {}
    }
}

fn reply(status: StatusCode, body: &Value) -> Response {
    (
        status,
        [(header::CONTENT_TYPE, "application/json")],
        body.to_string(),
    )
        .into_response()
}

async fn health(State(app): State<Arc<App>>) -> Response {
    reply(
        StatusCode::OK,
        &json!({ "ok": true, "version": env!("CARGO_PKG_VERSION"), "markets": app.tools.hub.keys() }),
    )
}

async fn rpc(State(app): State<Arc<App>>, headers: HeaderMap, body: Bytes) -> Response {
    let sent = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok());
    if app
        .token
        .as_ref()
        .is_some_and(|t| sent != Some(&format!("Bearer {t}")))
    {
        return reply(
            StatusCode::UNAUTHORIZED,
            &json!({ "error": "unauthorized" }),
        );
    }
    let Ok(request) = serde_json::from_slice::<Value>(&body) else {
        let error = json!({ "code": -32700, "message": "Parse error" });
        return reply(
            StatusCode::BAD_REQUEST,
            &json!({ "jsonrpc": "2.0", "error": error, "id": null }),
        );
    };
    match app.tools.handle(&request).await {
        Some(response) => reply(StatusCode::OK, &response),
        None => StatusCode::ACCEPTED.into_response(),
    }
}
