# order-flow-rs

BTC、ETH 的实时订单流：接收 10 家交易所的成交，每 5 分钟汇总成一份给交易系统用的上下文。一个程序，内存约 20 MB，不需要交易所 API key。

- **`/orderflow/v1/`**：交易系统用的 HTTP 接口。替代原来「Node 采集 + Python 快照 + Python 网关」三个程序，地址、鉴权和字段不变。
- **`/mcp`**：[order-flow-mcp](https://github.com/zadescoxp/order-flow-mcp) 的 4 个接口，可以替换原程序。

## 部署

- **Docker（推荐）**：见 [deploy/README.md](deploy/README.md)，含 API key 和 HTTPS。
- **二进制文件**：从 [Releases](https://github.com/Seranor/order-flow-rs/releases) 下载，有 Linux x86_64、Linux ARM64（静态编译，任何发行版可用）和 macOS ARM64。

```bash
./order-flow-rs --port 3333 --db orderflow.db --keys keys.sha256
```

不加 `--db` 和 `--keys` 时只提供 `/mcp`。全部参数见 `--help`，每个参数都有对应的环境变量。
WebSocket 连接会忽略 `HTTPS_PROXY`。

## 交易系统接口

请求头带 `X-API-Key: <key>` 或 `Authorization: Bearer <key>`。`symbol` 可写 `BTCUSDT`、`ETHUSDT`，默认 ETH。

| 接口 | 内容 |
|---|---|
| `GET /orderflow/v1/context?symbol=` | 当前状态，见下 |
| `GET /orderflow/v1/snapshots?symbol=&market=&since=&limit=` | 历史快照，默认最近 2 小时、500 条 |
| `GET /orderflow/v1/health` | 最近一次快照的时间；超过 10 分钟 `ok` 为 `false` |

`context` 的主要字段：

| 字段 | 含义 |
|---|---|
| `slot`、`ageMin`、`stale` | 最新一期的结束时间（UTC）、距今分钟数、是否超过 15 分钟 |
| `spot`、`perp` | 现货、永续各一份，不混算 |
| └ `w5m`、`w15m`、`w60m` | 实际覆盖分钟数、Delta、成交量、主动买占比（%）、价格变化（%） |
| └ `sessionCvd`、`vwap`、`streamAgeS` | 从程序启动开始累计，重启归零 |
| └ `coveredS` | 最近一期实际覆盖的秒数，低于 240 应降级使用 |
| `oiUsd`、`oiChange15mPct`、`oiChange60mPct`、`fundingPct` | OKX 永续的美元持仓量、变化和资金费率 |
| `liqAbovePrice`、`liqBelowPrice` 等 | 清算位估算（币安数据的模型，不是交易所数据） |
| `label` | 新多进场、新空进场、空头回补、多头投降、中性混合 |
| `notes` | 现货永续背离、吸收嫌疑、数据过期等提示 |

永续数量是多家交易所折算成币后相加，只适合看方向和占比，不要与现货比绝对值。

**与原网关的差异**

| 情况 | 原网关 | 本程序 |
|---|---|---|
| 中间缺了几期 | 用更早的数据补满窗口，仍标 15、60 分钟 | 窗口变短，`minutes` 如实减少；OI 变化返回 `null` |
| OKX 断线超过 3 分钟 | 继续用最后一次的持仓量 | `oiUsd` 为 `null` |
| 最近 4 小时没有快照 | 400 | 503 |
| 评级 `state`、`state15`，按 IP 限流，一次性领取 key | 有 | 没有 |

## MCP 接口

| 接口 | 内容 |
|---|---|
| `get_market_snapshot` | 参考价、会话统计、1/5/15 分钟买卖量与 Delta、各交易所连接状态 |
| `get_derivatives` | OKX 永续的持仓量、资金费率、标记价、指数价 |
| `get_liquidation_levels` | 清算位估算 |
| `watch_markets` | 开始接收某个市场的行情 |

没有鉴权，除非设置 `--token`。

**比原程序更准的地方**

| 问题 | 原程序 | 本程序 |
|---|---|---|
| 取不到 OKX / Gate 的合约单位 | 按 1 计算，BTC 成交量放大 100 倍 / 10000 倍，状态仍会恢复为 `live` | 这家的成交不计入，状态为 `error`，持续重试 |
| Gate 小数张数 | 被截成整数，不足 1 张的变成 0 | 请求精确张数 |
| Hyperliquid 重连后重发的近期成交 | 重复计入 | 去重 |

**没有实现**：盘口、成交量分布、爆仓、大单、信号文字等字段返回 `null`（快照里的 `not_computed` 会列出）；`get_derivatives` 只有 OKX；不能用 `venue` 指定单个交易所。

**行为不同**：只订阅成交，`last_data_s_ago` 是距上一笔成交的秒数。断线后按 1、2、4…30 秒重试；25 秒收不到任何消息，或 5 分钟没有成交，就主动重连。断线期间的成交不补。

## 交易所

- 永续 9 家：Binance、Bybit、OKX、Hyperliquid、Bitget、Deribit、Gate、Kraken、HTX
- 现货 8 家：Binance、Coinbase、OKX、Bybit、Bitget、Gate、Kraken、HTX
- KuCoin 不接（连接被拒绝，HTTP 403）

服务器所在地区要能访问这些交易所。例如 Binance 会拒绝部分地区（HTTP 451 或 403），这时永续和现货都会少掉最大的一家，清算位估算也没有。

## 开发

| 目录 | 内容 |
|---|---|
| `src/flow/` | 移植自 order-flow-mcp：交易所协议、连接重连、成交聚合、清算位、MCP |
| `src/context/` | 5 分钟快照、SQLite 存储、上下文计算、HTTP 接口 |
| `tests/fixtures/` | 原程序和原 Python 网关对固定输入算出的结果，Rust 版必须一致 |

跟进原版更新、继续移植其余功能，见 [docs/UPSTREAM.md](docs/UPSTREAM.md)。

```bash
cargo test
python3 scripts/compare.py http://127.0.0.1:3333 http://127.0.0.1:3334   # 与原程序同时运行时对比实时数值
```

发布新版本：改 `Cargo.toml` 的 `version`，提交后推送同名标签（如 `v0.2.0`），GitHub Actions 会编译三个平台的二进制文件、发布 Release 和 Docker 镜像。

## 许可证

Apache-2.0，见 [LICENSE](LICENSE) 和 [NOTICE](NOTICE)。
