# 跟进原版 order-flow-mcp

`src/flow/` 移植自 [order-flow-mcp](https://github.com/zadescoxp/order-flow-mcp)，`UPSTREAM_COMMIT` 记录对应到原版的哪个提交。
语言不同，不能用 git 合并，只能逐项移植。本文是继续移植、或以后全部移植时的地图。

**一条规则：`src/flow/` 不引用 `src/context/`。** 移植原版只动 `src/flow/`，交易系统用的接口不受影响。

## 原版更新了，怎么跟

```bash
scripts/upstream.sh changes          # 原版自 UPSTREAM_COMMIT 以来改了哪些文件
scripts/upstream.sh fixtures main    # 用原版最新代码重算对照样本
cargo test                           # 失败的地方就是行为变了、需要跟着改的地方
```

改完后把新的提交号写进 `UPSTREAM_COMMIT`，和对照样本一起提交。

对照样本只覆盖成交聚合和清算位。交易所协议的改动（`src/lib/adapters/`）要看 `changes` 列出的差异，再连真实行情验证。

## 文件对应

| 原版 | Rust | 状态 |
|---|---|---|
| `src/lib/adapters/*.ts` | `flow/venue.rs` | 成交、OKX 衍生品；没有盘口、爆仓、KuCoin |
| `src/lib/adapters/base.ts`、`siebly.ts` | `flow/stream.rs` | 重连逻辑自己写，不依赖各家 SDK |
| `src/lib/managers/marketDataManager.ts` | `flow/engine.rs`、`flow/market.rs` | 秒级成交条、会话统计；没有 K 线、盘口采样 |
| `src/lib/engine/analytics.ts` | `flow/engine.rs` | 成交量 z 值、已实现波动率、VWAP |
| `src/lib/engine/liquidationLevels.ts`、`src/liqlevels.ts` | `flow/liquidation.rs` | 完整 |
| `src/lib/engine/derivatives.ts` | `flow/market.rs` | 只有 OKX 单家数值，没有跨所汇总和 OI 历史 |
| `src/views.ts` | `flow/engine.rs`、`flow/market.rs` | `snapshotView`、`derivativesView` 的一部分 |
| `src/market.ts`、`src/resolve.ts` | `flow/market.rs` | 只有 BTC、ETH，只有全交易所汇总 |
| `src/server.ts`、`src/index.ts` | `flow/mcp.rs`、`main.rs` | 只有 HTTP，没有 stdio |
| `src/lib/engine/` 的 `orderFlowEngine`、`imbalance`、`depthHistory`、`microstructure`、`surfaces`、`venues`、`spotPerpCvd` | — | 没有移植 |
| `src/screener*.ts`、`src/tui.ts`、`src/alerts.ts` | — | 没有移植 |

## 接口对应

| 需要的数据 | 接口 | 状态 |
|---|---|---|
| 成交、OKX 衍生品、币安历史 | `get_market_snapshot`、`get_derivatives`、`get_liquidation_levels`、`watch_markets` | 已有，未实现的字段为 `null` |
| 现有秒级成交条 | `get_flow_series`、`get_spot_perp_flow`、`list_active_markets`、`list_markets`、`unwatch_market`、`scan_markets` | 没有，不用接新行情 |
| 逐笔成交记录 | `get_trades`、`get_big_trades`、`get_venue_comparison` | 没有，要在引擎里保留逐笔成交 |
| 分价位成交量 | `get_footprint`、`get_volume_profile` | 没有，要在引擎里按价位累计 |
| 盘口 | `get_order_book`、`get_liquidity_heatmap`、`get_microstructure_events`、`get_surface` | 没有，要接盘口行情，内存会明显增加 |
| 爆仓 | `get_liquidations`、`wait_for` | 没有，要接爆仓行情 |
| 网页 | `open_screener` | 没有 |

表里从上到下，移植难度大致递增。

## 加一种新行情（盘口、爆仓、其他交易所的持仓量）

1. `flow/venue.rs`：在 `subscriptions` 里加频道，在 `Event` 里加一种事件，在该交易所的解析函数里产出它。用真实报文写测试。
2. `flow/stream.rs`：在 `on_message` 里把新事件交给 `Market`。连接、心跳、重连、合约单位都不用动。盘口这类增量行情，断线重连后要清空重建。
3. `flow/market.rs`：在 `State` 里存数据，加读取方法。
4. `flow/mcp.rs`：在 `call` 和 `descriptions` 里加接口，名称、参数、字段沿用原版。
5. `tests/gen_fixtures.ts`：加一段，让原版对固定输入算出结果，Rust 测试逐字段比对。

## 加一个币种

在 `flow/market.rs` 的 `BASES` 里加上，快照采集会自动包含它。先确认两件事：每家交易所都有这个币的永续和现货（原版的 `src/lib/config/coinListings.ts` 有清单，例如 Deribit 只有 BTC、ETH），以及各家的合约代码写法一致。
