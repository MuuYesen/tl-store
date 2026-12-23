# TL-Store

**TL-Store 是 TradeLearn 的适配器集合**，负责接入不同的交易平台与行情来源。适配器按组件独立维护，用户通过 TradeLearn 的 Store 接口配置和使用。

当前发行包为 `tl-store`，首个内置组件是 **cTrader**，导入路径为 `tl_store.ctrader`。当前支持的框架为 NautilusTrader，用于承接执行与行情能力；后续适配按组件扩展。

<a id="use-with-tradelearn"></a>
## 接入 TradeLearn

TradeLearn 负责可选依赖的版本锁定：

```sh
python -m pip install "trade-learn[nautilus,tl-store]==0.3.2"
```

**正式 TradeLearn 0.3.2 选择 Store 0.2.1a4，而不是 a8。** 安装 extra 不会自动选择新 Store。请使用所选 TL 发行版对应的版本和导入方式；新的 `bt.stores.NautilusStore`、普通 `bt.Strategy` 透明接线仍属 TL 后续候选，不能套用到旧正式版。

a5新增原生只读观察状态及有界订单／成交分页，a6新增标准 NA 盘口订阅和只读拒绝码。适配器独立升级不要求未变化的 TradeLearn 代码同时发行。

0.2.1a8已正式发布，修正零数量盘口、非完整观察簿删除幂等和清理错误遮蔽原始错误。a7的盘口观察精度修复保留；旧发行字节不覆盖。公开版本元数据与文件SHA为安装依据，随包对应源码保留其构建时快照。

显式 `trade-learn==0.3.2` + `tl-store==0.2.1a8` + 官方 `nautilus_trader==2.0.0rc7` 已在Mac CP313实际安装、pip check及76项适配器/工厂/原生节点测试通过；这不修改032 extra中的a4锁，也不表示全部策略或自然券商能力已重新验收。新组合应显式选择版本，不与旧extra的不同固定版本混装。

## 独立安装

当前已发布版本为 **0.2.1a8（Alpha）**，使用 CPython **3.13 或 3.14**：

```sh
python -m pip install "tl-store==0.2.1a8"
python -m pip check
```

当前实现依赖固定为未修改的官方 `nautilus_trader==2.0.0rc7`。构建和离线测试通过，不代表真实券商账户已获得全部能力或交易权限。

| 平台 | 已发布 wheel | 验证范围 |
| --- | --- | --- |
| macOS Apple Silicon | CPython 3.13 / 3.14 | 已安装运行离线测试；3.13完成随包对应源码离线重建 |
| Linux x86_64，glibc 2.34+ | CPython 3.13 / 3.14 | 已安装运行离线测试；3.13完成随包对应源码离线重建 |
| Windows x64 | CPython 3.13 / 3.14 | 仅构建通过，尚无同等运行验证 |
| Linux ARM64，glibc 2.34+ | CPython 3.13 / 3.14 | 仅构建通过，尚无同等运行验证 |

本次发行矩阵不包含 macOS Intel wheel。

## 当前框架：NautilusTrader

```python
from tl_store import ctrader
```

除通过TL接入外，当前适配器也可独立用于NautilusTrader，不要求安装TL或监控服务。适配器提供 `CTraderDataClientFactory`、`CTraderExecutionClientFactory`、账户配置及原生扩展 `tl_store.ctrader._native`。通过官方 NA 客户端工厂接口装配；仅采集数据时使用数据工厂保留的只读会话，不必创建执行客户端。

配置、能力限制、只读采集和盘口接口见 [cTrader 使用说明](adapters/ctrader/README.md)。

## 能力与边界

- 券商元数据解析、报价、账户观察、执行报告、普通 Market IOC、撤单及指定持仓平仓。
- 复用原生 `DepthBook` 输出标准 NA 已观察盘口；真实账户／品种的深度权限须单独核验。
- 时间 K 线使用官方 NA 内部聚合，不另建聚合或执行循环。
- Limit、止损、追踪和关联单仍有适配器实现限制，不能从 NA 枚举或券商协议能力推断已支持。
- 缺少的盘口源时间、完整性和报价数量不伪造为真实市场事实。

## MT5 Demo 候选

Nautilus 标准行情与执行工厂可装配只读观测。MT5 的 `MT5ExecutionClientFactory` 使用 `MT5ReadOnlyExecutionConfig`，核验网关和账户身份，通过受限只读会话提供标准报告。MT5 历史模式继续使用受保护的 `history-mode` 文件。cTrader 的工厂从 `CTraderConfig.read_only` 选择只读会话。只读执行客户拒绝提交、修改和撤销订单。公用 `tl_store.observation_metadata.ObservationMetadata` 用于标注标准数据或报告无法表达的来源事实。

直接读取 MT5 原生账户、报价和有界历史的宿主使用 `tl_store.mt5.readonly.MT5ReadOnlyMarketLease`。传入 `MT5DataConfig` 和登记币种。Store 验证网关角色、账户身份、币种和品种，退出时关闭会话。Demo 资格文件使用同模块的 `load_demo_read_plan`。

`tl_store.mt5.execution.MT5MarketExecution` 提供单账户的市价 IOC/FOK 执行内核，首次连接须通过 Demo 身份、账户币种、对冲模式、EA 和空仓挂单检查。

执行订阅的原生 `ORDER_STATE_PLACED` 与本次请求回执中的券商票据、品种、客户端订单 ID 和策略 magic 一致时，才向策略发布独立 `OrderAccepted`。`STARTED` 只表示券商接受前的检查，终态和成交查询不能反推确认回调。针对同一票据的订单和成交读取同时发出，后续原生事务可唤醒重查。真实回报仍需订单终态及逐 deal 对账；原有持久意图锁覆盖整个过程。

已发布的真实成交在意图结果持久化后触发一轮后台账户余额与全账户持仓读取。周期账户查询共用同一读取任务。读取期间发生的新成交合并到下一轮，断开时取消读取。未读到完整持仓时只保留已证实的余额，持仓证据留空。
平仓须提供稳定持仓 ID，发送前用当前票号验证方向、数量和策略 magic。
主动撤单只作用于当前持久提交意图对应、仍在券商工作的精确订单。执行端核对票据、品种、客户端订单 ID 和策略 magic，随后单次发送 MT5 原生移除请求。原提交的历史对账仍负责发布已发生的成交和订单终态。撤单结果不明确时关闭执行会话，由原未决提交阻止重启继续交易。现有市价 IOC/FOK 委托类型及启动挂单检查保持原约束。
发布核对时，交易端 `market_intents` 的提交键对应网关 `outcomes` 的 `mt5:` 键。网关撤单键为 `mt5-cancel:<login>:<magic>:<client_order_id>:<ticket>`。每条撤单记录归属同一账户下的原提交键，已结算时需匹配已确认的券商票据；缺少结果的网关记录仍属于未决。
执行实例须使用独立持久目录。未决意图会阻止重启后开启执行，待经券商订单和成交对账处理。
候选数据与执行客户端使用当前会话两条新鲜报价校准券商时钟。回放报价保留在原生采集路径，实时秒线从校准后的新报价开始。
候选执行工厂已通过正式 NautilusTrader `2.0.0rc7` 的离线 LiveNode 装配和回环执行测试。`tl_store.mt5.store.build_adapter` 可离线验证 Store API 2 和 BTCUSD 一秒 mid 行情装配。装配要求独立的只读与执行监听端口及令牌，以及保留未决订单的原生对账策略。
启动与重连候选按券商订单、成交、稳定持仓标识对账。使用独立查询补齐窗口边界的开仓或平仓成交，核对活动委托和持仓在读取期间保持一致。
适配器确认成交时会保存券商原始时间和 UTC 结果，重连按原订单或成交票号读回。缺失有效时钟证据或存在未决意图时停止启动。
未发布的源码候选 `0.2.1a9` 声明 `tradelearn.store_adapters` 中的 `mt5 = tl_store.mt5:build_adapter`。发现入口不会读凭据、打开网络或启用交易。使用配置装配前须安装 MT5 可选依赖 `tl-store[mt5]`；cTrader 的 API 和安装路径继续沿用。
`MT5StoreConfig.allow_demo_read` 默认为 `False`，两个客户端均保持离线。显式设为 `True` 后，仅允许行情工厂对所登记 Demo 网关做只读资格连接，并核验网关角色、服务器、原生账号、Demo 模式、品种和账户币种。独立开关 `allow_demo_execution` 默认为 `False`。同时显式启用两个开关时，交易节点通过执行网关核验 Demo 账户、对冲模式、时钟、持仓、挂单及意图日志，再接受市价 IOC/FOK 委托。真实 Demo 验收仍待完成。

```sh
python -m pip install '.[test]'
python -m pytest -q adapters/mt5/tests
```

<a id="build-and-test"></a>
<a id="daily-settlement"></a>
## 券商日结能力（`daily_settlement`）

适配器可选暴露同名能力，供 TradeLearn 在每日收盘采样时取当日官方记录并写 `broker_daily`。协议与类型见 [`tl_store/settlement.py`](adapters/ctrader/python/tl_store/settlement.py)；TradeLearn 只依赖协议，按「执行客户端是否有 `daily_settlement`」检测：有就调用，没有就不写、不报错，不按券商名分支。

```python
async def daily_settlement(self, window: SettlementWindow) -> DailySettlement
```

- `SettlementWindow(from_ns, to_ns)`：UTC 纳秒 `[from, to)`，至多 31 天，非法抛 `ValueError`。
- `DailySettlement` 各部分相互独立：
  - `fills: tuple[FillReport] | dict | None`，窗口内官方成交：要么 `FillReport` 元组（TradeLearn 自行汇总），要么券商记录比 `FillReport` 更全时适配器给出现成的**日汇总** `dict`（`tl_store.settlement.summarize_fills`：`count` 与 `total`，有开/平信息时再分 `open`/`close`/`other`，每组含 `quantity`、`notional` 及券商自带的 `commission`/`fee`/`swap`/`profit`；某分项并非每笔都有就不写，绝不写部分和）。MT5 由原始成交汇总（一天数千笔的高频策略也只写合计；网关把一页判为过大时自动二分）。
  - `positions: tuple[PositionStatusReport] | None`，采样时刻的未平仓持仓（空元组 = 空仓）。
  - `account: AccountState | None`，采样时刻的账户。
  - `flows: tuple[dict] | None`，非交易资金流水（Nautilus 无标准对象）：`{"id","at_ns","kind","amount","ccy","native_type"}`，`kind` ∈ `deposit|withdrawal|interest|swap|fee|dividend|tax|correction|bonus|unclassified`，`amount` 为十进制字符串（入金正、出金负）；无法分类写 `unclassified`，不得丢弃或猜成出入金。
- `complete`（只读属性）= `{fills, positions, flows}`，某部分为 `None` 即该项 `False`；TradeLearn 原样写入 `broker_daily.p.complete`，读方视为未知，不补零。
- 失败与超时：**不抛异常**（取消除外）。对应部分为 `None`，`error` 写首个失败原因；收盘采样不因此阻塞。
- 当前实现：MT5（`MT5ExecutionClient.daily_settlement`，成交汇总与流水取自同一次 `deals` 取数——每笔只取一次，成交汇总含开/平拆分与券商自带 profit/swap/fee，持仓取当前未平仓，不走整段对账快照）。cTrader、IBKR 后续实现同名能力；未实现者不暴露该方法。

## 构建与测试

使用 Rust **1.97.0**、CPython 3.13/3.14、maturin **1.13.1**；发行元数据以根目录 `pyproject.toml` 为准。

```sh
python -m pip install "maturin==1.13.1"
python tools/check_release.py
python tools/build_release.py --out raw-dist
cargo vendor --locked --versioned-dirs \
  --manifest-path adapters/ctrader/native/Cargo.toml recipient-vendor
```

逐个处理实际生成的 wheel，将占位文件名替换为真实名称：

```sh
python tools/finalize_wheel.py raw-dist/<wheel>.whl dist/<wheel>.whl \
  --vendor-dir recipient-vendor
python tools/check_release.py --wheel dist/<wheel>.whl
```

构建器启用优化和编译路径重映射。Linux必须通过 manylinux 2.34 审计，不能靠重命名伪造 ABI 兼容。CI构建八个 wheel，在 macOS ARM64／Linux x86_64运行离线测试，并在其3.13任务中离线重建对应源码；Windows／Linux ARM64只证明构建。

本地一键复现（macOS arm64 已验证，约 1 分钟编译、venv 约 200MB，Rust 构建目录另占约 400MB）：

```sh
uv venv --python 3.13 .venv && source .venv/bin/activate   # 若设置了 CONDA_PREFIX 须先 unset
uv pip install "pytest>=9,<10" "websockets>=15,<16" "nautilus_trader==2.0.0rc7" "maturin==1.13.1"
maturin develop --release --uv        # 构建并以可编辑方式装入原生扩展
python -m pytest -q adapters/ctrader/tests adapters/mt5/tests \
  --ignore=adapters/ctrader/tests/test_store.py
```

通过数随提交变化，以 CI 为准（2026-12-12 main `9a9263f` 上 MT5 适配器 149 通过、1 跳过）。本地 venv 里若已装过旧版 wheel，`test_public_namespace` 对已装元数据的版本比对会失败，重新执行 `maturin develop` 即可。不想本地编译时，可改为安装 CI 产物 wheel：`python -m pip install --no-deps dist/*.whl` 后运行同一条 pytest。

独立测试需先安装已构建的原生扩展：

```sh
python -m pip install "pytest>=9,<10"
python -m pytest adapters/ctrader/tests \
  --ignore=adapters/ctrader/tests/test_store.py
cargo test --locked --manifest-path adapters/ctrader/native/Cargo.toml --lib
```

`test_store.py` 另需兼容的 TL adapter API 2／interface 1。测试采用合成身份、回环传输和确定性事件，不连接真实账户或下单。

发行工作流读取成功且源码一致的 CI 产物，通过 GitHub OIDC 发布 PyPI；整理文档不要求重新构建或覆盖已发布 wheel。

## 使用说明

项目仍在持续完善，建议先在测试环境验证，再根据实际需求使用。请妥善保管账户与凭据，避免提交敏感信息。

许可见 [LICENSE](LICENSE)、[COPYING](adapters/ctrader/COPYING)、[COPYING.LESSER](adapters/ctrader/COPYING.LESSER) 和 [NOTICE](adapters/ctrader/NOTICE)。
