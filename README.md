# 监控程序

Hyperliquid统一账户永续与Binance现货/永续的组合配置、订单关联及切换方式见 [Hyperliquid适配说明](docs/HYPERLIQUID.md)。现有Binance配置和启动命令保持兼容。

Lighter 永续目前仅开放账户接口和原始回包采集，启用方式见 [Lighter 只读采集](docs/LIGHTER.md)。

## 多账户独立组合

终端按账户分块显示配置中的市场权益，不再固定保留 PM / USDM / Spot 三组列。`legs` 按配置顺序显示；旧式配置按 `spot`、`futures`、`hyperliquid` 在文件中出现的顺序显示，停用市场不占列。每条腿下显示 REST、私有流和整数 MMR；同一 PM 账户的现货和期货注明共用权益，不展示成两份独立资产。

邮件“收益与成交量”表下显示各配置市场的当日资费明细：不同交易所显示如“Binance资费 / Hyperliquid资费”，同一交易所按市场区分如“Binance现货资费 / Binance USDM资费”。原表的“费率损益”仍为合计，收益公式及 Excel 不变。明细是当前交易日已写入 `funding.jsonl` 的金额，零不代表接口健康；历史记录来源不明确时单列“未归属资费”，不强行归到某一条腿。

`config/accounts.local.json` 的 `accounts` 列表继续引用各单账户配置；每份配置独立选择 Binance / Hyperliquid / OKX 组合，不要求所有账户使用同一方案。启动命令不变：`uv run binance-monitor`。

### 最新账户示例与配置模块

三个 `config/account_*.local.example.json` 均采用 `legs`，仅为填写参考，不会自动加载或覆盖实际 `.local.json`：

| 示例文件 | 第一条腿 | 第二条腿 |
|---|---|---|
| `account_dh.local.example.json` | Binance spot | Hyperliquid perp |
| `account_mfx.local.example.json` | Hyperliquid perp | OKX perp |
| `account_zdl.local.example.json` | Hyperliquid perp | OKX perp |

`first`、`second` 是腿名称，不是固定交易所。每个账户分别填写自己的实际账户地址和凭证，Hyperliquid 的地址占位文字必须替换为真实的 `0x` 加 40 位十六进制地址（不是代理钱包地址）。
OKX 需填写 API Key、Secret Key、Passphrase；Binance 的 `key_type: auto` 沿用自动识别签名类型。
`usd_to_usdt`/`usdc_to_usdt` 的 1.0 是估值假设，不是自动获取的实时汇率。`token_rates` 用于其他币种换算，`symbol_map` 用于交易对名称映射；两者都不是订单配对规则表。
普通配对规则仍在 `core/order_linking.py::RULE_TABLE` 维护，示例不再添加 `matching_rules`。
主服务按顶层 `rest_interval_seconds` 采集权益；OKX 的 `reconcile_interval_seconds` 是成交/资金费核对间隔，另有成交触发和报告前核对。更多限制见 [OKX 接入说明](docs/OKX.md)。

`config/` 既包含配置数据，也包含读取与校验代码，职责如下，无需移到连接或采集目录：

| 模块 | 职责 |
|---|---|
| `credentials.py` | 读取账户明确指定的 Binance 密钥或环境变量，检查凭证成对性；不负责实际签名 |
| `legs.py` | 解析交易所/市场组合，检查腿数量、共享账户及凭证一致性 |
| `okx.py` | OKX 配置类型、三项凭证、地址、间隔校验；供主服务与独立采集共用 |
| `settings.py` | 邮件配置，以及可选独立报表命令的配置加载；不是整个监控程序的统一设置入口 |

这些模块不存真实密钥，也不运行采集连接；网络请求和签名在 `connections/`，采集调度在 `collectors/`。实际账户配置的加载入口目前仍在 `collectors/account_monitor.py::load_config`，本次不为整理目录改变它。

- 每个 `account_id` 必须唯一，仅使用字母、数字、下划线或连字符。
- 未指定 `output_dir` 时，原始数据默认写入 `runtime/<account_id>`；已显式设置的路径保留。不同账户的运行目录不得相同或相互嵌套，启动时会检查。
- 同一监控账户内的 `pm_margin` 与 `pm_um` 共用一个 PM 连接，显式填写的凭证必须一致；不同监控账户可以使用不同凭证。
- **凭证变更说明：不再自动读取公共 `BINANCE_*` 环境变量覆盖账户配置。** 使用配置文件中的 `api_key` / `secret_key` 不受影响；若通过环境变量管理凭证，必须在相应账户/腿中明确指定名称，且不能同时填写明文凭证。例如：

```json
{
  "exchange": "binance",
  "market": "usdm",
  "credentials": {
    "api_key_env": "ZDL_USDM_API_KEY",
    "secret_key_env": "ZDL_USDM_SECRET_KEY",
    "key_type": "auto"
  }
}
```

旧式配置也支持在顶层、`spot` 或 `usdm` 中直接填写这两个 `*_env` 字段。可选 `key_type_env` 同样需显式指定。环境变量缺失时拒绝启动，不回退到其他账户的凭证。

报告仍按各账户生成 Excel 并统一发邮件，普通配对、Exposure 计算和邮件格式不变。定时报表生成及发送在后台线程串行执行，普通邮件与 09:30 最终邮件不会相互改写附件；这不是跨进程锁，不要同时另起 CLI 报告进程操作相同输出。每次报告的配对和成交统计使用同一份成交记录及标的别名快照，生成期间的新成交在下一次报告纳入。交易对汇总应用 `config/underlying_alias.json` 的映射，但成交明细保留原始交易对。

本地部署按照`启动步骤`标题下的步骤实施

## 环境

python 3.11+

## 功能：公共最优报价采集

在`config/accounts.local.json` 的
`market_data` 处配置控制共享采集器，默认启用，缓存30秒（每订阅最多10000条），
每次实际成交保存此前30秒及此后10秒的报价更新。所有账户共用市场/交易对订阅，
重叠成交窗口通过写入游标合并。

## 回调数据目录

```text
runtime/
├─ zdl/YYYYMMDD/
│  ├─ trade_callbacks.jsonl
│  ├─ matches/AAVE.jsonl
│  ├─ matches/SUI.jsonl
│  ├─ unmatched.jsonl
│  ├─ exposure_matches.jsonl
│  ├─ exposure_remain.jsonl
│  ├─ funding.jsonl
│  └─ equity.json
├─ mfx/YYYYMMDD/
└─ dh/YYYYMMDD/
```
`all_callbacks.jsonl`保存全部订单状态，
`trade_callbacks.jsonl`保存配对所需记录，`equity.jsonl`作为账户快照，保留当日9：30和当前的账户信息用于权益计算，
本项目设计成交单(成交，部分成交，部分撤回)分为matched，unmatched，exposures_matches和exposures_remain
对应`matches/*.jsonl`为各个交易对对冲配对记录，`unmatched.jsonl`为未配对记录，主要是程序对冲失败超时或者手动平敞口记录，
`exposure_matches.jsonl`是将未配对订单做二次配对，主要按照buy,sell方向撮合，`exposure_remain.jsonl`是二次撮合后剩余微小数量记录，
`funding.jsonl`则是账户资费记录，采用rest定时采集和wss实时推送相互验证，所以记录中可以看到两种方式的资费记录

行情按本地接收时间、自然日和小时保存，例如：
`runtime/raw/20260909/spot/AAVEUSDC/15.jsonl`、
`runtime/raw/20260909/futures/AAVEUSDT/15.jsonl`。
字段为 `receivedTimeMs`、`eventTimeMs`、`transactionTimeMs`、`updateId`、
`sequence`、`bidPrice`、`bidQty`、`askPrice`、`askQty`，精度保留6位8位或者10位。
窗口采用本地接收时刻对齐，交易所成交时间保存，供后续分析。
该文件同时保存成交触发、实际可用缓存起点、连接和断线事件，可以查看log/*run.txt进行排查。
首次订阅之前、网络断开期间、缓存达到条数上限被淘汰的行情无法补回。

一个小时结束60秒后压缩为 `.jsonl.gz`，压缩/写入在后台进行。
仅行情 `runtime/raw` 保留今天及前两天，定时删除更早的自然日目录；
账户原始回调和收益文件不受清理影响。
所有账户在该市场/交易对均无挂单连续60秒，且成交保存窗口结束后，
关闭对应连接并释放缓存。有活跃挂单即使长时间没有回调也继续订阅。

启动及每60秒用所选产品的REST校准挂单：普通Spot `/api/v3/openOrders`、PM Margin
`/papi/v1/margin/openOrders`、PM UM `/papi/v1/um/openOrders`、普通USDⓈ-M
`/fapi/v1/openOrders`。按返回结果发现并维护交易对；
成交回调仍会即时创建交易对订阅，因此不依赖历史 JSONL 扫描。首次部署且从未收到回调的既有挂单也能通过该接口发现。

现货使用一条 combined `bookTicker` WebSocket，期货使用另一条 combined WebSocket。
交易对变化时通过连接内的 `SUBSCRIBE` / `UNSUBSCRIBE` 消息动态更新，不重建连接；只有真正断线时才自动重连。
行情写入队列有上限，磁盘跟不上时淘汰最旧行情；
连接、重连、退订和存储异常记录到运行日志。成交窗口、连接状态和退订等关键事件使用独立的无淘汰队列，优先落盘。

这是一个只读监控程序，不涉及下单操作。一个常驻进程同时监控数个子账户，持续保存成交 JSONL，并按固定间隔自动完成配对、权益/收益计算、Excel/HTML 生成和邮件发送。

## 启动步骤

推荐使用uv环境

克隆项目，安装uv

windows:
```powershell
git clone https://github.com/mengxin000/py_account_monitor.git
powershell -ExecutionPolicy ByPass -c "irm https://astral.sh/uv/install.ps1 | iex"
```

linux:
```powershell
git clone https://github.com/mengxin000/py_account_monitor.git
curl -LsSf https://astral.sh/uv/install.sh | sh
```
## 配置

每个账户一个配置文件，凭证直接放在账户文件中：

以三个账户为例

windows:
```powershell
cd py_account_monitor
Copy-Item config/account_zdl.local.example.json config/account_zdl.local.json
Copy-Item config/account_mfx.local.example.json config/account_mfx.local.json
Copy-Item config/account_dh.local.example.json config/account_dh.local.json
```
linux:
```powershell
cd py_account_monitor
cp config/account_zdl.local.example.json config/account_zdl.local.json
cp config/account_mfx.local.example.json config/account_mfx.local.json
cp config/account_dh.local.example.json config/account_dh.local.json
```
分别编辑三个文件，填写 `api_key`、`secret_key`、`subaccount_email(可以跳过)、spot.mode和futures.mode`。
API Key 只需读取和用户数据权限。

表示现货用普通现货，期货用普通合约
```json
  "spot": {
    "mode": "spot"
  },
  "futures": {
    "mode": "usdm"
  },
```
表示现货用PM现货，期货用PM合约
```json
  "spot": {
    "mode": "pm_margin"
  },
  "futures": {
    "mode": "pm_um"
  },
```

也可用 `key_type` 明确指定。例：
```json
"spot": {
  "mode": "spot",
  "key_type": "auto"
},
"futures": { "mode": "usdm" },
```
`key_type`支持 `auto`、`hmac`、`ed25519`。

账户文件用 `spot.mode` 和 `futures.mode` 分别选择产品。顶层
`api_key` / `secret_key` 是 spot 凭证；下层usdm `api_key` / `secret_key` 是futures凭证
默认自动识别 HMAC 或 Ed25519；

支持的模式：`spot.mode` 为 `spot`（普通现货）、`pm_margin`（PM Margin 现货）或
`none`；`futures.mode` 为 `pm_um`（PM U 本位期货）、`usdm`（普通 USDⓈ-M 期货）或
`none`。

PM 和 USDⓈ-M 私有流每 30 分钟续期。USDⓈ-M 同时订阅订单、账户和
`listenKeyExpired` 事件；服务端错误、key 过期、续期返回不同 key 都会触发重新订阅。
重连和正常退出只关闭本地 WebSocket，不删除可能由交易程序或其他监控共享的账户 listenKey。
运行日志记录连接、首个事件处理成功、续期和具体故障阶段，不记录密钥或完整认证 URL。
此处修复的是连接管理；历史断线期间漏掉的成交仍需另外补查，不会自动回填。

**事实上无需修改key_type，只需填入密钥和模式，再配置邮箱发送，就可以使用uv启动**

## 创建多账户总配置和邮件配置：

windows:
```powershell
Copy-Item config/accounts.local.example.json config/accounts.local.json
Copy-Item config/email.local.example.json config/email.local.json
```

linux:
```powershell
cp config/accounts.local.example.json config/accounts.local.json
cp config/email.local.example.json config/email.local.json
```

在accounts.local.json配置要监控的账户，将其填入`accounts`，
其中`first_report_delay_seconds`: 60,`report_interval_seconds`: 1800   用于调整邮件发送的时间，
first_report_delay_seconds是程序启动后第一封邮件发送时间，report_interval_seconds是下一封邮件发送间隔时间，单位为秒

要将邮件「基础币汇总」里的近 7 日收益替换为固定起算日累计，在多账户配置中设置 `"trade_profit_start_day": "20261201"`（示例日期；按 09:30 交易日，含起算日），重启生效。未设置或填 `null` 时保留近 7 日口径。

首次从已有的 `matches/*.jsonl` 和 `exposure_matches.jsonl` 取历史结果，不重放原始成交。每个账户的 `runtime/<account_id>/daily_trade_profit.json` 按日保存结果；09:30 结报覆盖上一交易日条目，普通邮件用当日最新结果加上此前累计，不重复入账。只累计普通配对与 Exposure 配对收益，不含资金费和基差；Excel 不变。

`config/accounts.local.json` 可添加以下配置，将外部 JSON 附加到定时邮件和 09:30 换日邮件：

```json
"spot_futures_enable": true,
"spot_futures_url": "D:\\binance_spot_futures\\data\\spot_futures.json"
```

开启后，每次发送前复制最新文件到 `output/spot_futures.json` 并附加发送。关闭或未配置 `spot_futures_enable` 时不复制、不附加。相对路径以项目目录为基准；配置修改后重启生效。复制失败时写入运行日志，照常发送原有报告，不附加上一次的 JSON。

`email.local.json` 使用 `mailboxes` 配置有序邮箱池。每个邮箱需要唯一 `id`，以及自己的 SMTP 地址、凭据和 `daily_recipient_limit`；达到额度后程序自动使用下一个有额度的邮箱。`recipients` 和 `cc` 是所有发件邮箱共用的收件列表。旧版单邮箱字段仍兼容。

例如以两个 163 邮箱发送：
```json
{
  "mailboxes": [
    {"id":"primary","address":"smtp://smtp.163.com:587","user":"monitor@163.com","pass":"app-password","sender":"monitor@163.com","use_starttls":true,"daily_recipient_limit":288},
    {"id":"reserve-1","address":"smtp://smtp.163.com:587","user":"monitor2@163.com","pass":"app-password","sender":"monitor2@163.com","use_starttls":true,"daily_recipient_limit":288}
  ],
  "recipients": ["trader1@example.com", "trader2@example.com"],
  "cc": [],
  "subject_prefix": "数据报表"
}
```

每次报告任务在发送前按 To+CC 收件人数预留额度；一次报告任务只记一次，即使内部 SMTP 连接重试也不重复扣数，成功失败均保留计数。`daily_recipient_limit` 按过去 24 小时滚动计算，不在午夜或 09:30 清零。用量仍写入 `runtime/email_pool_usage.jsonl`，原账本无需迁移，重启后继续累计；旧的无时区时间戳按服务器本地时区读取，新记录使用 UTC。所有邮箱的剩余额度都不够时，跳过本轮发送并记入运行日志。

## 启动

对于 Binance USDⓈ-M + Hyperliquid 组合，每轮正式报告同时在同目录生成独立的 `basis_diagnostic.html`，不随邮件发送。取当日第一份时间对齐的双边持仓为诊断基准；部署当天不会回填 09:30。双边诊断快照随 `equity.json` 保存并在同一交易日重启后恢复。此表不改变正式损益、权益基准或原波动损益。

激活uv并将项目依赖与环境进行同步：


```powershell
source ~/.bashrc
uv sync
```


运行：
```powershell
uv run binance-monitor
```
程序启动后会同时执行：

1. 每个账户每 5 秒 REST 获取账户权益和持仓，只保留当日 09:30 基准与最新权益状态
2. WebSocket 接收成交和订单回调，并按交易对写入 JSONL；
3. 在 `00:05、08:05、16:05` 查询一次已结算资金费率；
4. 每 30 分钟读取当天所有 JSONL，按照规则配对；
5. 生成每个账户的 Excel 和 HTML；
6. 一封邮件发送多个账户的汇总 HTML 和多个 Excel 附件；
7. 网络断开自动重连，程序重启后仍从 JSONL 和 `equity.json` 重新计算。

停止程序使用 `Ctrl+C`。不再需要单独运行采集、重放、报告或发邮件命令。

连接成功、断线、自动重连、账户采集、成交写入、报告生成和邮件发送都会追加到
`log/YYYYMMDDrun.txt`；终端只显示每秒刷新的状态面板和错误摘要。

## 核心逻辑

标准订单与交易所组合规则表见 [docs/ORDER_LINKING.md](docs/ORDER_LINKING.md)。保留现有收益公式，关联歧义会停止本轮回放，避免误入 Exposure。

OKX 已接入主服务的账户调度、逐笔成交标准化、配对、权益基准和资金费报表；原始独立采集入口仍可用于排查。配置和边界见 [docs/OKX.md](docs/OKX.md)。未扩展 OKX 网页盘口。

配对规则位于`core/legacy_matching.py`，撮合回放位于`replay/batch_replay.py`

报告和excel位于 `output/<account_id>/YYYYMMDD/`。

