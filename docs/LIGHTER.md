# Lighter 只读采集

在已有账户配置的 `legs` 中添加一条 Lighter 腿，和原有的 Binance 腿并列；也可只配置 Lighter 做采集：

```json
"second": {
  "exchange": "lighter",
  "market": "perp",
  "account_index": 12345,
  "rest_interval_seconds": 60
}
```

把 `12345` 换成实际子账户索引，然后照常启动监控服务。此阶段不需要 API Key 或钱包私钥。不配置 Lighter 时，原有账户行为不变。REST 默认每 60 秒取一次账户快照；WebSocket 持续订阅 `account_all`，断线退避重连。原始 JSON 回包存入 `runtime/<account_id>/YYYYMMDD/lighter/callbacks.jsonl`，按本地 09:30 换日，订阅快照和实时更新分别标记 `isSnapshot: true/false`。

这份数据不进正式成交、配对、资费、权益或日报。若同账户配置了 Binance，正式报告仍只计算已接入报表的腿；仅配置 Lighter 的账户不生成正式报告。未经真实账户验证，不把 `account_all` 当作保证完整的成交明细。

## 单独探测

在项目目录运行，把 `12345` 换成实际 Lighter 子账户的 `account_index`：

```powershell
uv run python -m connections.lighter 12345 --watch-seconds 60
```

探测器连接主网，输出原始账户 REST 数据和 `account_all` WebSocket 快照/更新到标准输出；不下单、不写正式成交日志、不触发邮件。省略 `--watch-seconds` 则只查一次 REST。输出包含账户持仓和余额，分享前请脱敏。

可加 `--funding` 在终端隐藏输入 Lighter 只读 token，查询最近一页持仓资金费。不要填写钱包私钥或交易 API 私钥。仅用于确认回包，尚未接定时补查、分页入账或正式报表。

进入正式监控前的核对项：

- 账户：确认子账户索引和接入环境，在同一时点比对界面权益、可用余额与持仓。
- 回调：区分订阅初始快照和更新；确认多笔部分成交、重连重放及成交去重字段。
- 账单：确认已结算资金费的正负号、币种和时间戳；市场费率不等于到账流水。
- 配对：先确认另一条腿的交易所，并采一组实际对冲的两端成交 ID 和对应数量；不要按成交时间猜测配对。

参考 [REST 账户接口](https://github.com/elliottech/lighter-python/blob/main/docs/AccountApi.md#account)、[官方 WebSocket 客户端](https://github.com/elliottech/lighter-python/blob/main/lighter/ws_client.py)。
