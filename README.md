# order-flow-rs

[order-flow-mcp](https://github.com/zadescoxp/order-flow-mcp) 的 Rust 改写版，只保留 orderflow 栈用到的 4 个接口。
地址、接口名、参数和用到的返回字段都不变，`app.py`、`collect_oi.py`、`collect_flow.py` 不用改。

| 接口 | 内容 |
|---|---|
| `get_market_snapshot` | 参考价、会话统计（VWAP、累计 Delta）、1/5/15 分钟买卖量与 Delta、各交易所连接状态 |
| `get_derivatives` | OKX 永续的持仓量、资金费率、标记价、指数价 |
| `get_liquidation_levels` | 清算位估算（币安 K 线 + 持仓量历史的模型，不是交易所数据） |
| `watch_markets` | 开始接收某个市场的行情 |

另有 `GET /health`。只支持 BTC、ETH，永续与现货分开统计。

- 永续 9 家：Binance、Bybit、OKX、Hyperliquid、Bitget、Deribit、Gate、Kraken、HTX
- 现货 8 家：Binance、Coinbase、OKX、Bybit、Bitget、Gate、Kraken、HTX
- KuCoin 不接（连接被拒绝，HTTP 403）

## 运行

```bash
cargo run --release -- --http --host 127.0.0.1 --port 3333 --watch BTC,ETH
```

`--watch` 只启动永续；现货在第一次请求时启动，或用 `watch_markets` 启动。
全部参数见 `--help`。不需要任何 API key。

- 不走代理：WebSocket 连接会忽略 `HTTPS_PROXY`。
- 换掉原程序时，compose 里用 `node -e` 写的健康检查要一起改，Rust 镜像里没有 node。

## 与原程序的差异

对照版本：`f87d1a3`，并按线上做法禁用 KuCoin。

**数据更准的地方**

| 问题 | 原程序 | 本程序 |
|---|---|---|
| 取不到 OKX / Gate 的合约单位 | 按 1 计算，BTC 成交量放大 100 倍 / 10000 倍，状态仍会恢复为 `live` | 这家的成交不计入，状态为 `error`，持续重试 |
| Gate 小数张数 | 被截成整数，不足 1 张的变成 0 | 请求精确张数 |
| Hyperliquid 重连后重发的近期成交 | 重复计入 | 去重 |

**没有实现，返回 `null`**

- 快照：`price.mid`、`price.spread_bps`、`volume_profile`、`order_book`、`derivatives`、`liquidations_5m`、`big_trades_5m`、`recent_micro_events`、`signals`。返回里的 `not_computed` 会列出这些字段。
- `get_derivatives`：`aggregate` 为 `null`，`venues` 只有 OKX，没有 `oi_changes` 和 `oi_history`。
- 不支持 `venue` 指定单个交易所，会返回错误。

**行为不同**

- 只订阅成交，不订阅盘口，所以 `last_data_s_ago` 是距上一笔成交的秒数，冷清的市场会偏大。
- 连接断开后按 1、2、4…30 秒重试。25 秒收不到任何消息，或 5 分钟没有成交，就主动重连。

**与原程序相同，使用时注意**

- 会话统计（VWAP、累计 Delta）从启动开始累计，重启归零。
- 断线期间的成交不补。
- `as_of` 是服务器当前时间，不是交易所时间。OKX 断线后会继续返回最后一次的持仓量，`as_of` 看不出来。

## 测试

```bash
cargo test
```

`tests/fixtures/` 是原程序对固定输入算出的结果，由 `tests/gen_fixtures.ts` 生成，Rust 版必须逐字段一致。

两个程序同时运行时，可以对比实时数值：

```bash
python3 scripts/compare.py http://127.0.0.1:3333 http://127.0.0.1:3334 --every 300 --times 12
```

## 代码结构

| 文件 | 内容 |
|---|---|
| `src/venue.rs` | 各交易所的地址、订阅和报文解析 |
| `src/stream.rs` | 连接、心跳、重连、合约单位 |
| `src/engine.rs` | 秒级成交聚合、会话统计、参考价 |
| `src/liquidation.rs` | 清算位估算 |
| `src/market.rs` | 市场状态与返回内容 |
| `src/mcp.rs`、`src/main.rs` | MCP 接口与 HTTP 服务 |

## 许可证

Apache-2.0，见 [LICENSE](LICENSE) 和 [NOTICE](NOTICE)。
