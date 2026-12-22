//! The MCP tools over JSON-RPC: the four order-flow-mcp tools the orderflow stack
//! calls, with the same names, arguments and field names. Stateless.

use super::liquidation::Levels;
use super::market::{Hub, Market, resolve};
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::Duration;

const PROTOCOLS: [&str; 4] = ["2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"];

pub struct Tools {
    pub hub: Arc<Hub>,
    pub levels: Arc<Levels>,
}

impl Tools {
    /// The reply to one JSON-RPC message; None for notifications.
    pub async fn handle(&self, request: &Value) -> Option<Value> {
        let id = request.get("id")?;
        let params = &request["params"];
        let result = match request["method"].as_str() {
            Some("initialize") => {
                let asked = params["protocolVersion"].as_str();
                Ok(json!({
                    "protocolVersion": PROTOCOLS.into_iter().find(|p| Some(*p) == asked).unwrap_or(PROTOCOLS[0]),
                    "capabilities": { "tools": {} },
                    "serverInfo": { "name": "order-flow-rs", "version": env!("CARGO_PKG_VERSION") },
                }))
            }
            Some("ping") => Ok(json!({})),
            Some("tools/list") => Ok(json!({ "tools": descriptions() })),
            Some("tools/call") => {
                let (body, failed) = match self
                    .call(
                        params["name"].as_str().unwrap_or_default(),
                        &params["arguments"],
                    )
                    .await
                {
                    Ok(value) => (value, false),
                    Err(message) => (json!({ "error": message }), true),
                };
                let mut result =
                    json!({ "content": [{ "type": "text", "text": body.to_string() }] });
                if failed {
                    result["isError"] = json!(true);
                }
                Ok(result)
            }
            _ => Err(json!({ "code": -32601, "message": "Method not found" })),
        };
        Some(match result {
            Ok(result) => json!({ "jsonrpc": "2.0", "id": id, "result": result }),
            Err(error) => json!({ "jsonrpc": "2.0", "id": id, "error": error }),
        })
    }

    async fn call(&self, name: &str, args: &Value) -> Result<Value, String> {
        match name {
            "watch_markets" => {
                all_venues(args)?;
                let symbols = args["symbols"].as_array().ok_or("symbols must be a list")?;
                let watch = |s: &Value| {
                    Ok(self.hub.watch(
                        s.as_str().ok_or("symbols must be strings")?,
                        market_type(args)?,
                    ))
                };
                Ok(
                    json!({ "watching": symbols.iter().map(watch).collect::<Result<Vec<Value>, String>>()? }),
                )
            }
            "get_market_snapshot" => self.with_market(args, Market::snapshot_json).await,
            "get_derivatives" => self.with_market(args, Market::derivatives_json).await,
            "get_liquidation_levels" => {
                let symbol = format!("{}USDT", resolve(symbol(args)?)?);
                let window = args["window"].as_str().unwrap_or("24h");
                let (levels, columns) = (
                    count(args, "levels", 5, 20)?,
                    count(args, "columns", 12, 48)?,
                );
                self.levels.view(&symbol, window, levels, columns).await
            }
            _ => Err(format!("Unknown tool \"{name}\"")),
        }
    }

    async fn with_market(&self, args: &Value, view: fn(&Market) -> Value) -> Result<Value, String> {
        all_venues(args)?;
        let (market, _) = self.hub.open(symbol(args)?, market_type(args)?)?;
        let wait = args["wait_seconds"]
            .as_f64()
            .unwrap_or(10.0)
            .clamp(0.0, 30.0);
        let ready = market.wait_ready(Duration::from_secs_f64(wait)).await;
        Ok(if ready {
            view(&market)
        } else {
            market.no_data_json()
        })
    }
}

fn symbol(args: &Value) -> Result<&str, String> {
    args["symbol"]
        .as_str()
        .ok_or_else(|| "symbol is required".into())
}

fn market_type(args: &Value) -> Result<Option<&str>, String> {
    match &args["market_type"] {
        Value::Null => Ok(None),
        v => v
            .as_str()
            .map(Some)
            .ok_or_else(|| "market_type must be a string".into()),
    }
}

/// Only the aggregate of every exchange is available.
fn all_venues(args: &Value) -> Result<(), String> {
    match args["venue"].as_str() {
        None | Some("all") => Ok(()),
        Some(v) => Err(format!("venue \"{v}\" is not supported; only \"all\"")),
    }
}

fn count(args: &Value, name: &str, default: usize, max: usize) -> Result<usize, String> {
    match &args[name] {
        Value::Null => Ok(default),
        v => v
            .as_u64()
            .map(|n| n as usize)
            .filter(|n| (1..=max).contains(n))
            .ok_or_else(|| format!("{name} must be 1 to {max}")),
    }
}

fn descriptions() -> Value {
    let symbol = json!({ "type": "string", "description": "BTC or ETH, in any common spelling" });
    let kind = json!({ "type": "string", "enum": ["perp", "perpetual", "spot"], "description": "perp (default) or spot" });
    let wait = json!({ "type": "number", "minimum": 0, "maximum": 30, "description": "Seconds a market that just started may take to deliver data (default 10)" });
    let market = json!({ "type": "object", "properties": { "symbol": symbol, "market_type": kind, "wait_seconds": wait }, "required": ["symbol"] });
    json!([
        {
            "name": "get_market_snapshot",
            "description": "Reference price, session totals and VWAP, and buy/sell volume and delta over 1, 5 and 15 minutes, summed over every exchange.",
            "inputSchema": market,
        },
        {
            "name": "get_derivatives",
            "description": "OKX perpetual open interest, funding rate, mark and index price.",
            "inputSchema": market,
        },
        {
            "name": "get_liquidation_levels",
            "description": "Estimated liquidation clusters above and below price, modelled from Binance klines and open-interest history. Not exchange data.",
            "inputSchema": { "type": "object", "required": ["symbol"], "properties": {
                "symbol": symbol,
                "window": { "type": "string", "enum": ["12h", "24h", "3d", "7d"], "description": "History (default 24h)" },
                "levels": { "type": "integer", "minimum": 1, "maximum": 20, "description": "Clusters per side (default 5)" },
                "columns": { "type": "integer", "minimum": 1, "maximum": 48, "description": "Heatmap time columns (default 12)" },
            } },
        },
        {
            "name": "watch_markets",
            "description": "Start streaming markets. They keep streaming until the server stops.",
            "inputSchema": { "type": "object", "required": ["symbols"], "properties": { "symbols": { "type": "array", "items": symbol }, "market_type": kind } },
        },
    ])
}
