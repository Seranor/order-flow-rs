//! The port of order-flow-mcp: exchange streams, aggregation and the MCP tools. It
//! follows the original's behaviour, and nothing in here depends on `crate::context`,
//! so more of the original can be ported without touching the rest.
//! docs/UPSTREAM.md maps the original's files to these modules.

mod engine;
pub mod liquidation;
pub mod market;
pub mod mcp;
mod stream;
mod venue;
