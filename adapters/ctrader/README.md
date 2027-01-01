# cTrader 适配器

cTrader是 **TradeLearn适配器集合TL-Store** 的首个内置组件，导入路径为 `tl_store.ctrader`。安装命令、Python／平台范围见[集合说明](../../README.md)。

当前组件通过未修改的官方 `nautilus_trader==2.0.0rc7` 承接执行与行情，也可独立装配到该框架。

## 配置

`CTraderConfig` 管理预期券商登录号、允许品种、环境、凭据和传输容量。`CTraderDataClientFactory`／`CTraderExecutionClientFactory` 接入官方 NA 工厂接口；只读采集仅需数据工厂的保留会话。

`CTraderCredentials` 按实例接受应用Client ID／Secret和初始OAuth Access／Refresh Token，或已管理的令牌状态路径及grant标识。真实凭据和状态文件不得提交Git。owner／follower共享原有刷新锁及原子状态；follower不初始化或轮换令牌，同一grant不要启动多个刷新owner。

TradeLearn绑定由 `build_adapter` 提供（adapter API 2／Backtrader interface 1）。简洁参数为 `account`、`demo`、`credentials{client_id,client_secret,access_token,refresh_token}`。`account` 接受字符串或正整数**券商登录号**，不是内部cTrader账户ID，认证后解析并校验后者；`demo=True`为Demo，`False`为Live，不能隐式切换环境。旧写法 `practice` 与平铺的 `client_id` 等启动即报错并给出新写法。

已有托管凭据可使用 `token_state`、`grant_id`、`token_role`，复用同一OAuth状态。可选参数 `trader_id`、`strategy_id`、`economics`、`require_flat_on_connect`、`queue_capacity`、`max_history_records`、`history_lookback_ms`、`request_timeout_ms` 映射原配置，不另建账户声明。未知、冲突、错型参数拒绝；交易仍需账户绑定的费用证据，版本匹配不能绕过该门。不填 `strategy_id` 时由 TradeLearn 按策略类名生成（需 trade-learn>=0.6.0；旧版启动即报错并提示升级）；MT5 的 `MT5StoreConfig` 不带 `strategy_config` 时同样。

高级 `CTraderStoreConfig` 组合 `CTraderConfig`、官方 `LiveNodeConfig`、可选 `StrategyConfig`、本地状态目录和权威账户provider。数据／执行客户端各配置一个 `CTRADER`。高级配置与简洁参数互斥。

公开Store的导入和启动方式由所选TradeLearn发行版决定，见[版本兼容](../../README.md#use-with-tradelearn)；不能把候选语法当成旧wheel已支持。

## 行情与执行

当前支持元数据解析、报价、账户观察、执行报告、普通Market IOC、撤单、指定hedged持仓平仓，以及下述已观察盘口。Limit、Stop／StopLimit、追踪和Bracket／OCO关联单仍有实现缺口，不代表券商协议不支持；不隐式启用NA仿真。

TL行情编译使用准确的券商品种名和元数据确认标的及资产类别。`timeframe`／正整数 `compression` 支持Seconds、Minutes、Days、Weeks、Months、Years；MicroSeconds必须是整毫秒。`price`为小写 `bid`／`ask`／`mid`，时间边界由固定NA内部聚合器负责。此路径不接受LAST、外部bar、tick-count或volume bar，不补空秒、不隐式回填历史。报价数量缺失时编码为0，并非观察到的成交量。

持仓及费用必须来自权威事实，不能用余额替代权益、缺费补0或猜测仓位。`require_flat_on_connect` 是明确准入政策；指定平仓须核归属、路由和数量，普通反向单不自动等于hedged平仓。

### 品种交易状态（InstrumentStatus，候选未发布，随 tl-store 合并发版）

数据客户端实现 Nautilus `subscribe_instrument_status`：订阅（含重连后重新订阅）先推当前状态，之后在周日程边界即时推送转换，并每5分钟重读 `symbol_details` 以接受 `tradingMode`、日程、假日变更（不依赖 `ProtoOASymbolChangedEvent`）。状态完全由券商 `schedule`（自周日00:00起的墙钟秒，`scheduleTimeZone`，含夏令时）、`holiday`（`holidayDate`天数、可年度循环、当日 `startSecond`／`endSecond`，二者皆0为整日，按假日自带时区）和 `tradingMode` 推导，实现见 `market_status.py`，无本地硬编码时段。

| 券商状态 | action | is_trading | is_quoting |
| --- | --- | --- | --- |
| 日程外／假日 | `CLOSE` | false | false |
| 日程内，`ENABLED` | `TRADING` | true | true |
| 日程内，`DISABLED_*` | `HALT` | false | true |
| 日程内，`CLOSE_ONLY_MODE` | `PAUSE` | false | true |
| 无日程或不可读 | `NONE` | 未设 | 未设 |

`ts_event` 为状态真实开始的日程边界（如周五收盘时刻），日程窗口之外取评估时刻，因此重连重推同一状态不会改变其事件时间。`reason` 记录原因（含假日名称），`trading_event` 为稳定短码。通用日志字段 `StatusSnapshot.fields()`／`InstrumentStatusFeed.fields(instrument_id)` 给出与 Nautilus 同名字段，仅在日程可知下一次开市时附加 `next_open_ns`。`tradingMode` 的 1／2／3 沿用既有原生下单闸门（只有 `CLOSE_ONLY_MODE` 允许平仓）；官方协议注释对 `DISABLED_WITHOUT_PENDINGS_EXECUTION` 与 `CLOSE_ONLY_MODE` 的说明互相矛盾，以原生闸门为准；Demo 当前三个品种均为 `ENABLED`，未能实测其他取值，故不改。

2026-12-12 Demo 10126161 只读实测（EURUSD／XAUUSD／BTCUSD）：时区为 IANA 名（`America/New_York`），周起点为周日 00:00（外汇周日 17:01 开），日内有约 2 分钟休整，假日带自有时区（`Europe/Bucharest`），整日假日起止秒均 0，提前收盘以 `endSecond=86399` 表示至日终，`tradingMode` 为整数 0。推导出的开休市与实际行情一致：休市期间 EURUSD／XAUUSD 订阅只收到 1 条快照，BTCUSD 12 秒内 29 条。

休市或 `HALT` 时执行端在 `OrderSubmitted` 后以 `OrderRejected`（原因以 `MARKET_CLOSED` 开头，不发往券商）回报；`CLOSE_ONLY_MODE` 只拒绝非减仓单。日程缺失或不可读不拦截，由券商裁决。Windows 需 `tzdata`（已作为平台依赖声明）。

## 构建与验证

常规构建、测试和平台资格统一见[根目录说明](../../README.md#build-and-test)。保持Cargo.lock、许可、原生身份和RECORD一致，不给旧二进制换版本标签。Windows／Linux ARM64构建成功不等于实际运行验证。

可选交叉构建工具 `tools/export_target_python_abi.py` 及 `tools/build_release.py --target ... --target-python-abi ... --target-python-dir ...` 使用校验过的目标ABI导出，不用宿主ABI冒充目标；仍需对应工具链和目标平台安装检查。外置锁定vendor树使用 `--vendor-dir` 重映射源路径。普通用户优先安装wheel。

<a id="read-only-capture-seam-021a5"></a>
## 只读采集接口（0.2.1a5起）

仅数据集成可使用真实 `CTraderDataClientFactory(options)`，保留 `await factory.session.acquire(execution=False)`；不需要执行客户端、交易引擎或执行journal。保持原生事件reader健康，结束时正常释放租约，不为每次采样新建会话。OAuth owner／follower、刷新锁、原子令牌状态与账户绑定不变。

`await transport.state()` 返回原生 `session_id`、`epoch`、`revision`、`mono_ns`、`utc_ns`。不透明身份在保留连接内稳定，新连接更换身份；时钟为原生本地观察时点，不是券商事件时间。采样前后检查epoch／revision及健康状态，死连接报错，不在此调用内部重连；Python不能合成替代这些字段。

```python
page = await transport.request("orders", {
    "fromTimestamp": start_ms,
    "toTimestamp": end_ms,
})
```

`"deals"`同样返回原始券商分页并保留 `hasMore`。时间为非负整数，满足 `start <= end <= 2147483646000`；每页受 `max_history_records` 限制，超量或缺少布尔完整性标记拒绝。单页不代表整个历史区间完整，消费者仍须执行有界拆分／重试及原始事实校验。

使用既有Orders／Deals Open API消息，不另建协议。字符串白名单不含变更操作；`execution=False` 下直接调用原生 `mutate` 也会在journal或交易I/O前拒绝。该接口不增加Engine策略方法。

TL版本锁见[版本兼容](../../README.md#use-with-tradelearn)。公开wheel、只读观察及离线验证不证明真实账户具有深度或交易权限。

<a id="standard-observed-depth-a6"></a>
## 标准已观察盘口（0.2.1a6）

`CTraderDataClient` 实现 `_subscribe_book_deltas`、`_unsubscribe_book_deltas`、`_subscribe_book_depth`、`_unsubscribe_book_depth`，复用同一factory、`execution=False, market=True`租约和reader。

订阅要求 `BookType.L2_MBP`；`depth=None/0`选择已观察档位（输出上限1000），正整数选择前缀。最多10个品种，每品种10000原生条目，总容量100000。同品种不同订阅模式共享原生请求／订单簿，并发模式等待同一真实ACK；最后一个模式退订时发送一次原生退订。断连会退订并释放租约，未知退订失败不能算ACK成功。

原生 `DepthBook`／`depth_wire` 唯一维护quote ID、增改删、同价聚合、交叉／溢出／容量及身份校验；Python只是薄出口，不维护第二个簿。`OrderBookDeltas` 按已观察视图输出成组CLEAR＋ADD及MBP／最终记录标记；深度快照输出固定NA2rc7实际类型 `OrderBookDepth`，不使用该版本不存在的 `OrderBookDepth10`。二者沿标准 `_handle_data`／`_output.data` 输出。

### 缺失事实与时钟

协议2155没有源时间戳、源序号、全市场完整快照或客户订单数：

- `ts_event=0`、`sequence=0`表示不可用，不是已知源时间／序号。
- `ts_init`保留原生接收UTC时钟，不改成Python发布时间。
- 消费者源时间用null、`complete=false`；不添加完整 `F_SNAPSHOT` 声明。
- 订单数0表示元数据不可用，不代表真实没有订单。
- 原始价格／100000、数量／100通过Decimal及标的精度准确转换，不允许舍入。
- 深度事件不刷新QuoteTick的来源时钟或新鲜度。

传输epoch变化、错误身份／方向／价格／数量、协议／容量或精度失败会使原生簿失效，并沿既有失败路径关闭准入。新连接必须建立新簿，不隐藏重连或重放旧epoch。重复有效更新替换同quote ID，无法证明的重复删除保持失败关闭。消费者仅将标准已观察快照投影到当前视图；raw2155旁路只作证据，不再累计一份订单簿。

### 拒绝与账户权限

关联的只读50／2142错误只保留原始有界 `errorCode`，通过 `tl_store.ctrader.errors.CTraderRequestRejected.error_code` 提供。排除描述、账户及订单正文；缺失或不合法的code为None，不猜测错误码。其他原生错误保留原类型／原因。

真实账户／品种的深度权限、2157／2155或拒绝码证据须由授权只读消费者单独验证，不能用报价成功、工厂构造或离线测试替代；验证不使用交易订单。


### 盘口精度修复（0.2.1a7，已发布）

Open API盘口原生整数价格单位为1/100000，数量单位为1/100。标准NA book事件按五位价格、两位数量精确投影，不将观察到的流动性舍入或拒绝到可执行订单的price/size increment。盘口聚合、增删与epoch仍只由既有原生DepthBook负责；下单数量、订单步长、成交报告的准入守门不因此放宽。a6在盘口映射中复用了下单价格精度守门，会拒绝比交易digits更细的合法观察；a7已通过八个平台构建，Mac/Linux实际安装与对应源离线重建，正式PyPI文件已核对；Windows/Linux ARM64仍仅build-only，不覆盖a6文件。自然账户盘口资格由实际订阅与事件另验。

### 零数量、清理与资金来源修正（0.2.1a8，已发布）

异常退出保留原始采样/认证错误：halt、退订或释放期间的次级异常不替换第一原因；本消费者的引用仍在 finally 中释放，次级诊断单列保留。该修正已进入正式 wheel，并通过离线反例与标准 book 接缝回归。正式 a7 的真实联合失败保留为历史证据，新 a8 的自然联合仍须独立验收，不能因已收到两侧盘口便称整体采集通过；不会通过放宽 book 验证、伪造账户身份或另建连接绕过。


a8还修正非完整观察簿的删除幂等性：已删除或本 epoch 从未观察到的正整数 quote ID 再次删除是无变化操作，不能使整个 epoch 失效；未知删除也不能释放任何不存在的容量。错误身份、重复字段冲突、非法数值、超限、交叉簿与溢出仍拒绝，`complete=false` 和无源时间的事实保留。该确定性重复删除反例独立于自然失败根因；没有据此宣称账户首次认证错误或真实联合采集已修好。

a8按官方 `ProtoOADepthQuote.size` 的 uint64 契约接受零数量。原生簿保留该 quote ID 直到显式删除，但零贡献不进入聚合档位，标准 `OrderBookDepth` / `OrderBookDeltas` 不输出零数量 ADD。零数量不等于 `deletedQuotes`，仍占用有界 ID 容量；负数、非整数、溢出以及非法价格/身份继续使当前 epoch 失效。合成反例已在正式 a7 复现；a8精确main CI八任务成功，Mac/Linux实际安装、标准输出与对应源离线重建已验。一条后续自然失败帧的脱敏分类已直接确认两个size为零；旧帧原值未保留，不追认旧帧。自然消费新a8仍须受控复验，不能由离线通过代替。来源：[官方模型](https://help.ctrader.com/open-api/model-messages/#protooadepthquote)、[深度事件](https://help.ctrader.com/open-api/messages/#protoodepthevent)。

默认 cTrader broker 资金视图使用 Store 的标准原生账户投影（`account_provider='native'`：AccountState 的 `AccountBalance`，`getcash()` 为 free、`getvalue()` 为 total，与 MT5/IBKR 同一实现）；适配器不再把私有的 `ctrader_funds`/`ctrader_raw_snapshot`/`ctrader_executions` 放进 `AccountState.info`。显式自定义 provider 仍保留；没有 NAV/份额事实时不虚构 fundvalue/fundshares。

正式a8源码为 `3ab943d905c5ee3d86f9ca7f30420807e0abf334`；[精确main CI](https://github.com/MuuYesen/tl-store/actions/runs/43484575520)、[OIDC发行](https://github.com/MuuYesen/tl-store/actions/runs/43485928250)与[公开PyPI](https://pypi.org/project/tl-store/0.2.1a8/)分层可查。Windows/ARM仍仅构建；本次Mac CP313改用官方标准macOS26 ARM镜像，最低目标版本仍为macOS11.0。485个必要组件源文件、233个锁定crate源码及许可随wheel提供，不单独发布sdist。

### MT5 native history

For the registered ICMarketsSC-Demo source, Nautilus historical requests use the
gateway's read-only native rates and the broker calendar (17:00 New York close).
The authenticated history connection works without an EA quote subscription.
Pages contain completed bars, preserve broker trading-day labels and omit
ambiguous DST boundaries. Live quote clock calibration is independent.
