# Payment Execution Engine 架构评审

Stage 2C.0 设计提案，待人工批准。基线为 `feat/authenticated-admission-v2` 的 `93251bce4c4b53ef0c879e05b7f2f5022e875e6f`。新模型、任务和 Lua 操作均为后续实施项。

## 1. 沿用现有系统边界

| 组件 | 现状与执行阶段的缺口 |
| --- | --- |
| PaymentAttempt | UUID、锁定金额币种、Order/Reservation 复合外键及状态机已有数据库保护。服务在库存共享锁下检查两条截止线，并原子创建尝试和 Outbox。执行及对账租约已有截止字段，缺少所有权令牌、不可变的渠道账户绑定及可能已发送的持久标记。 |
| Outbox | `SKIP LOCKED`、发布租约和 Token 继续负责 Broker 投递。`PUBLISHED` 记录 Broker 接受消息。Dispatcher 当前仅扫描到期 PENDING 和过期 PUBLISHING。Broker 丢失已发布消息时须由 PG 扫描拾回。 |
| Order | 同一 Reservation 的非 FAILED 尝试阻止取消和替换。实际预留过期后，仍有未解决或成功支付的待付款订单进入 RECONCILING。活动订单唯一约束覆盖 PENDING_PAYMENT、RECONCILING、PAID 及 `paid_at IS NOT NULL`。 |
| Redis 库存 | Lua 已支持预留、释放、过期及检查。`CONSUMED` 是已有终态，重建已将它计入扣减量。现有回执审计识别 RELEASE / EXPIRE，后续须加入带操作 ID 的消费证据，沿用 Advisory Lock、双维护门、临时回放和快照验证。 |

基线定位见 [PaymentAttempt 模型](../payments/models.py)、[支付创建服务](../payments/services.py)、[Dispatcher](../payments/dispatcher.py)、[任务注册](../payments/tasks.py)、[订单模型](../orders/models.py)、[订单服务](../orders/services.py)、[释放与过期](../orders/release_intents.py)、[库存模型](../inventory/models.py)、[库存 Lua](../inventory/reservations.lua)、[库存锁](../inventory/coordination.py)、[库存恢复](../inventory/recovery.py)及 [Outbox 运维说明](PAYMENT_OUTBOX.md)。

渠道负责提供资金结果。PostgreSQL 保存核验后的资金证据与库存操作授权。Redis 执行库存投影。Celery 运送可重复的执行信号。

**核心不变量。** 渠道确认收款后先独立持久化资金证据。足额且可关联的证据经领域核验后，将 `PaymentAttempt.SUCCEEDED` 和成功意图作为同一业务事务提交。收到并验证对应消费回执后，才能在同一 PostgreSQL 事务把 Reservation 转为 CONSUMED、Order 转为 PAID 并填写 `paid_at`。已经 RELEASED 或 EXPIRED 的 Reservation 保持终态。

**已确认的业务裁决。** 库存截止线优先于渠道收款时间。即使 Provider 在截止前已收款，只要本地首次取得可信成功结果时任一截止线已到，且没有已提交的消费授权，就保存收款证据，将可正常关联的 PaymentAttempt 确认为 SUCCEEDED，成功意图进入 COMPENSATION_REQUIRED。冻结该笔交付，不消费 Reservation，不将 Order 标为 PAID，交人工退款或补偿。在 Reservation 行锁内完成截止前有效采样且最终提交的消费授权继续有效，可在截止后首次执行或重放原消费 UUID。历史账本冲突按第 4.1 节保留证据并升级。

## 2. PaymentAttempt 状态机与执行租约

| 当前 | 数据库允许的下一状态 | 服务规则 |
| --- | --- | --- |
| 新建 | DISPATCHING | 保留现有 INSERT 资格检查、Reservation 锁、历史失败及尝试编号约束。 |
| DISPATCHING | DISPATCHING、PENDING、UNKNOWN、SUCCEEDED、FAILED | 领取时可保持原状态。渠道已受理且处理中进入 PENDING，可能已发送且结果不明进入 UNKNOWN。渠道确认收款进入 SUCCEEDED。可信的终局未扣款，或能证明全局从未发出请求，才进入 FAILED。 |
| PENDING | PENDING、UNKNOWN、SUCCEEDED、FAILED | 查询显示仍处理中可保留 PENDING。查询超时、结果矛盾或无法核实时进入 UNKNOWN。仅可信资金终态可终结。 |
| UNKNOWN | UNKNOWN、PENDING、SUCCEEDED、FAILED | 保持可调度对账。可信的处理中结果可转 PENDING。终结要求可信资金证据。 |
| SUCCEEDED | SUCCEEDED | 重投只推进成功意图或补偿交接。退款或冲正另记资金动作。 |
| FAILED | FAILED | 旧消息退出。创建下一次支付尝试仍由现有服务按编号与资格规则处理。 |

矩阵之外的转换均禁止，包括 PENDING/UNKNOWN 回到 DISPATCHING、终态间互转和任何非 DISPATCHING 的初始状态。保留 `payment_attempt_status_transition` 触发器、终态时间字段 CHECK、身份和条款不可变、渠道单号写一次及删除保护。现有唯一约束限制每订单的尝试号、每 Reservation 的未决及成功尝试，以及现阶段按 provider 限制支付单号的唯一约束。M1 将支付单号唯一性迁移到第 3.1 节的渠道账户作用域。可信渠道证据及跨账本组合由服务校验。 [状态触发器](../payments/migrations/0003_require_dispatching_initial_status.py) · [INSERT 资格触发器](../payments/migrations/0005_payment_attempt_lifecycle.py)

### 领取、发送与接管

1. 任务仅携带 PaymentAttempt UUID。写操作先取现有库存共享 Advisory Lock，再按 Reservation → Order → OrderReleaseIntent → ReservationExpiryIntent（需要时）→ PaymentAttempt → 收款证据处理行 → PaymentSuccessIntent → Outbox（需要时）的顺序取锁。独立路径可跳过无关行。所有读写使用同一个数据库 alias。
2. 首次执行使用 `dispatch_lease_until` 和新 `dispatch_lease_token`。对账使用 `reconciliation_lease_until` 和新 `reconciliation_lease_token`。同一尝试只允许一种活跃租约。数据库时间决定到期。重复消息见有效租约便退出，只有领取成功者增加对应计数。
3. 首次发送前，在锁内重新核验 Order 仍为未付款 PENDING_PAYMENT、Reservation 为真实 HELD、Redis ZSET 及身份正确、维护门开放、无竞争释放/过期意图。PG 使用 `clock_timestamp()` 检查订单截止线，Redis TIME 检查预留截止线。在同一事务校验首次发送闸门、有效令牌及已绑定的渠道账户，提交只写一次的 `provider_dispatch_started_at`、渠道受理截止时间及已验证的发送金额与转换版本，再释放事务和锁。标记表示**可能已经发送**，包含写入标记后请求发出前中断。只有能证明该尝试从未获准发送且资格已终局失效时，才可用 `LOCAL_NOT_SENT_*` 终结。关闭发送闸门本身不触发终结。
4. Provider I/O 在所有 PostgreSQL 事务及库存锁之外，配置连接和请求超时。回写时重新取得所需业务锁，校验 `attempt_id + 允许的当前状态 + lease_token + lease_until > 数据库当前时间`，并更新 `updated_at`。失效令牌禁止更新尝试状态、渠道单号、租约、调度及关联账本。经过核验的迟到收款响应仍可独立追加证据，新所有者重读该证据并按需通过原账户查询，再推进状态。
5. 执行租约过期后，可信的未发送尝试可重新领取首次发送，仍需通过资格检查。新流程下未提交发送标记是依据，历史尝试须先核查。有标记但结果未保存则转 UNKNOWN 并查询。渠道成功已持久化时从成功意图续办。进程在最后一次本地检查后可能暂停，令牌只防本地旧写，渠道受理截止与同 Key 幂等负责外部重叠调用。

## 3. Provider Adapter 合同

| 接口或结果 | 约定 |
| --- | --- |
| `create_payment(idempotency_key, amount, currency, acceptance_deadline)` | `idempotency_key` 永远等于 PaymentAttempt UUID。使用已绑定的渠道账户、按第 3.2 节精确换算的金额及已提交的受理截止。渠道须按原作用域与 Key 对并发及重放去重，并拒绝条款变化。 |
| `query_payment(idempotency_key, provider_payment_id=None)` | 允许重复查询。渠道单号已知时使用单号并核对关联。首次回包丢失时须能按原 Key 找回交易，或有同等可靠的查询关联。 |
| `provider_payment_id` | 从可信结果首次赋值，之后保持不变。校验原 Key、渠道账户及条款，并执行第 3.1 节的冲突规则。 |
| `definitive_success` | 渠道确认已完成收款，并能匹配原交易、金额和币种。授权、受理和排队保留为未决结果。 |
| `definitive_failure` | 渠道提供可依赖的终局未扣款结论，并保证迟到请求无法改变该 Key 的结论。查询范围须覆盖原账户、原 Key 及原受理窗口。仅有封闭的终局无交易证明才可将未找到当作失败。 |
| `pending` / `unknown_result` | 可信的处理中状态为 pending。超时、普通未找到、认证错误、查询不可用、条款不符或结果矛盾为未知。保存规范化结果、证据引用及安全错误码。 |

### 3.1 渠道账户身份、支付单号与收款去重

`provider_account_ref` 为指向 PostgreSQL 渠道账户身份行的稳定外键。身份行的不可变自然键为 `(provider, environment, merchant_account_key)`，三列均非空并建 UNIQUE。生产与测试环境分别建立身份。只有 Adapter 证明实际 ID 命名空间还受子商户等维度约束，才将该维度纳入规范化的商户账户键。账户记录使用 `UNIQUE (id, provider)`，PaymentAttempt 以 `(provider_account_ref, provider)` 复合外键验证渠道一致。路由别名、版本和凭据轮换可变，既有尝试的账户绑定与作用域保持不变。首次发送、查询、终局失败判定、获批的同 Key 重发和退款均使用原账户。旧账户无法访问或返回越域结果时，保留未决状态并升级核查。

- PaymentAttempt 使用 PostgreSQL 部分唯一索引 `UNIQUE (provider_account_ref, provider_payment_id) WHERE provider_payment_id IS NOT NULL`。启用时加 CHECK，要求已有支付单号的行具备可信账户绑定。两个不同账户（含不同环境）允许同一个支付单号。账户内的同一渠道单号只能归属一个尝试，并发绑定由数据库唯一性裁决。
- 收款证据以 `UNIQUE (provider_account_ref, provider_collection_id)` 去重。`provider_collection_id` 是经验证、在该账户作用域内代表单笔实际收款的稳定标识。仅当 Adapter 证明支付单号与实际收款一一对应时才可用支付单号充当该键。一个支付单可包含多笔 capture 的渠道须返回稳定的实际收款 ID，且需验证部分或多笔收款如何归集。V1 仅对可关联且符合锁定条款的足额收款自动推进。
- 同账户支付单号被不同尝试认领，或同一收款键出现不同归属或金额时，保留原始绑定及规范化收款证据，单独追加冲突观测。每笔独立资金事实仍按收款键持久化。观测按账户和不可变规范化内容去重，保留原 Key、单号、收款键及条款差异。禁止自动更改归属、重复创建补偿或放行新支付。不同账户中的同值各自记账。
- M1 先盘点现有渠道单号并回填有可信来源的账户身份，保留原 `(provider, provider_payment_id)` 约束直到替代索引生效、兼容写入方已切换。无法确认历史作用域的记录保留原证据并阻止切换，禁止默认归入当前账户。若切换后已产生跨账户同值，恢复旧索引前需先审计回滚兼容性。

### 3.2 金额与币种的精确表示

PostgreSQL 的 `PaymentAttempt.amount`（Decimal）与 `currency` 是创建时从锁定 Order 持久化的不可变条款。Adapter 对每个账户及币种维护版本化的支持表，明确 API 采用整数最小单位或十进制字符串、每币种及渠道的最小货币单位、有效小数位、最小可收金额、最小增量与允许范围。币种本身的惯例不能替代渠道合同。

- 整数接口使用精确十进制运算计算 `amount × 10^e`，其中 `e` 为该账户和币种的渠道单位指数。只有结果为整数、满足增量及范围、逆换算精确等于锁定金额时才可发送。十进制字符串接口同样按渠道允许的精度和形式序列化，解析后必须精确等值。禁止二进制浮点与静默四舍五入。
- 在提交首次发送标记和发起网络调用前拒绝不支持的币种、不能精确表示的精度或越界金额。仅能证明全局未曾发放发送权限时，才可记确定的本地未发送失败。可能已发送的记录继续使用原条款和原账户查证。
- 首次发送标记同时固定转换版本和规范化发送值，后续查询、结果核验及获批重发、补偿均追溯原值。响应所报币种或按原规则逆换算的金额不符时保留证据，交人工核查，禁止推进消费。退款接口的金额格式也须在启用前单独验证。

### 3.3 请求受理窗口

渠道受理上限为两条截止线中较早者。首次发送标记与该绝对时刻一起提交。渠道应在受理端拦截迟到请求，启用条件见第 9.2 节。截止前已受理的交易可能晚到成功，收款事实仍需持久化。是否允许在条款相同、仍有资格且渠道幂等保证足够强时同 Key 重发，留待审批。可能发送后默认只查询。渠道幂等窗口耗尽且无可靠结论时交人工处理，保持 UNKNOWN。未来 Webhook 验证真实性和交易条款后走同一证据及确认入口。

## 4. 持久成功意图与库存消费

### 4.1 独立收款证据与成功意图

**证据追加权。** Worker 在确认响应真实性、原账户、原 Key 和已提交的发送记录后，可独立追加不可变的收款观测。租约有效与否均走同一路径，按第 3.1 节去重。在独立 PostgreSQL 事务提交观测和可扫描待处理项，保存来源、已核验的原 Key、金额币种、渠道时间与本地验证时间，以及安全的证据引用。另保存 PostgreSQL 记录观测的时间。渠道收款时间用于审计，消费授权仍由第 4.2 节的锁内采样裁决。旧 Worker 只可追加观测，不能更改既有证据或处理结论、PaymentAttempt 状态和渠道单号、租约与调度字段、Order、Reservation、成功意图或库存。账本禁止保存凭据与原始请求。未能匹配原交易的矛盾观测留待人工，禁止把它当成可关联的成功。

**业务推进权。** 新的有效租约持有人取得业务行锁后重读未处理的观测，核验可信足额收款，原子写入 `PaymentAttempt.SUCCEEDED`、`succeeded_at`、渠道单号和 `PaymentSuccessIntent.PREPARED`，并标记证据已关联。业务回写再次校验当前状态、令牌和有效期。纯资金和证据写入在共享 Advisory Lock 下使用 `require_open=False`，在 Redis 不可用时仍与独占库存恢复互斥。消费授权与落地通过两道库存维护门。

观测和本地确认之间崩溃时，由扫描任务领取待处理项并取得有效所有权。若另一笔 SUCCEEDED 已占用名额、渠道单号冲突或历史 FAILED 无法推进，本地确认事务回滚，已提交证据由后续事务登记为人工核查。登记前崩溃时扫描仍能拾回。证据入库与新尝试创建使用相同 Reservation 串行化边界，未结清的收款观测阻止新尝试。若新尝试早于迟到观测创建，保留两笔账本，后续首次发送资格检查拦下未获发送授权的竞争尝试，已有可能发送标记的交易进入人工查证。**独立落库、异常恢复和重试阻断均为启用首次扣款的前置条件。**

| 成功意图当前状态 | 允许的下一状态 | 提交条件 |
| --- | --- | --- |
| 新建 | PREPARED | 已核验并关联足额收款，与 PaymentAttempt.SUCCEEDED 同事务确认，无消费授权。 |
| PREPARED | DISPATCHING、COMPENSATION_REQUIRED | DISPATCHING 首次填写完整授权和固定 UUID。确定不能交付且从未授权时进入 COMPENSATION_REQUIRED。重复处理可读取原 PREPARED。 |
| DISPATCHING | DISPATCHING、APPLIED | 维持 DISPATCHING 时可更新运维元数据，保留原授权。核验消费回执后，APPLIED 与 Reservation CONSUMED、Order PAID 及 `paid_at` 同一事务提交。 |
| APPLIED | APPLIED | 重复任务核对终态。保留原授权，按第 4.4 节维护 Redis 投影。 |
| COMPENSATION_REQUIRED | COMPENSATION_REQUIRED | 保留收款事实与无授权结论，更新人工待办或独立退款账本引用。 |

表外状态转换均拒绝，包括 PREPARED → APPLIED、DISPATCHING → COMPENSATION_REQUIRED、两种终态的互转和回退。PREPARED 可更新非状态元数据，显式状态写入须遵守转换矩阵。第 7.4 节定义 PostgreSQL 强制保护。

**V1 已授权异常的结案选择。** DISPATCHING 保持授权，允许原 UUID 继续收敛。即使人工发现当前无法交付，V1 仍冻结并升级该项，保留库存扣减和证据，禁止线下先退款、撤销授权、改用其他消费 UUID 或直接归还库存。告警包含授权年龄与责任人。未来如批准人工撤销，须先持久撤销授权，并在 Redis 建立阻止迟到命令和旧代请求的栅栏。验证在线执行与离线重建均拒绝原授权后，才可释放库存或登记退款。V1 补偿候选必须能证明从未授予消费权，按已核验原收款去重，人工确认退款终态。

### 4.2 消费授权与两条截止线

本阶段采用**持 Reservation 行锁，在两条截止时间前完成有效采样，且该授权最终提交**作为裁决规则。PostgreSQL COMMIT 可以跨过截止时间。首次 Redis `consume` 和重放均可在截止后使用原 UUID。两条截止线限制新的授权，已获胜的授权继续占用原扣减。

1. **授权事务**。持有 `inventory_operation()` 的 session 级共享锁，按顺序取行锁。确认原 Order 仍是活动且未付款的 PENDING_PAYMENT，资金证据已关联，Redis HELD 记录的身份、数量、截止时间及 ZSET 分数匹配。检查完库存证据和竞争意图后，在 Reservation 锁内采样 Redis TIME，再用 PostgreSQL `clock_timestamp()` 复核两条截止时间，写入 DISPATCHING、固定 UUID、两条截止线及两侧决策时间。两侧有效样本均须严格早于两条截止线。Redis 以向下取整的 UTC 毫秒比较，避免精度转换把截止延后。锁等待前的时间无效。时钟偏差超出约定或样本陈旧时停止授权。
2. **确认后执行**。PG 明确已提交时才允许调用 Redis。COMMIT 回包丢失后换连接重读意图和授权字段。找不到已提交授权时禁止消费，若要重新评估则重新取锁及采样。在线连续操作保留原 session 共享锁，恢复重取。每次 `consume` 前复核持久授权及两道门，匹配回执后原子提交 CONSUMED、PAID、`paid_at` 与 APPLIED。Provider I/O 始终在事务和库存锁之外。
3. **竞争保护**。过期路径在同一 Reservation 锁下创建意图、执行 Lua 前都核对消费授权。已有合法过期意图先提交时，消费等待该意图确认。消费授权先提交时，等待中的过期、直接释放和重建规划都保留原扣减。到期扫描排除这些行并监控积压。普通取消已有非失败支付保护，底层 `release_reservation()` 须阻断冲突调用。
4. **失去资格仍未授权**。可信收款后，若任一截止线已到且无持久消费授权，或合法过期、释放已获胜，保留收款证据和 PaymentAttempt.SUCCEEDED，成功意图转 COMPENSATION_REQUIRED。即使渠道的可信收款时间早于截止，本地截止后才获得可信证据也无法补发或倒填授权。禁止消费、抢回库存或将 Order 标为 PAID，按原收款交人工退款或补偿。原待付款订单只有仍占活动名额时才可进入 RECONCILING。历史 CANCELLED、EXPIRED、SUPERSEDED 及替代订单保持原账本和 `paid_at`。无法判定交付事实时交人工核查。存在持久授权时执行第 4.1 节冻结规则。

| 持锁采样与提交结果 | 过期与消费的预期行为 |
| --- | --- |
| 两侧在截止前采样，PG 在截止后成功提交 | 消费授权获胜。等待的过期操作重读后让位，截止后首次执行及重放同一 UUID 均允许。 |
| 截止前采样，PG 回滚或确认未提交 | 无授权，禁止调用消费 Lua。过期可继续。重新评估必须重采样，截止已到时拒绝授权。 |
| COMMIT 响应丢失 | 先重读持久账本。已提交时仅继续原 UUID，无已提交授权时按上一行处理。 |
| 获取锁时已到截止，或任一有效样本等于、晚于截止 | 禁止新授权。无授权且确定无法交付时进入补偿，有合法过期操作时保留其归属。 |
| 截止前渠道已收款，截止后本地首次核实，且无已提交授权 | 保留证据和 SUCCEEDED，进入 COMPENSATION_REQUIRED。维持原库存生命周期，禁止消费和置 PAID。 |
| 合法过期或释放先完成，或过期意图已提交 | 禁止消费授权。先确认已有操作，再判断补偿。 |

### 4.3 Lua 新操作与原回放扩展

| 操作 | 后续契约 |
| --- | --- |
| `consume` 首次 | 沿用库存命名空间绑定和维护门。校验 UUID、Reservation ID、数量、`expires_at_ms`、订单截止线、持久授权的原始 Redis 决策时间及 HELD 的 ZSET 分数。决策时间须先于两条截止线。写 CONSUMED 原始回执并移除 ZSET 在同一 Lua 内完成。回执用 Redis TIME 记录实际执行时间，并标记 `receipt_source=REDIS_EXECUTION`。保持 stock 和原请求哈希。 |
| `consume` 重试 | 类型 CONSUME、同一 UUID、身份、条款、原决策时间全匹配且 ZSET 已无该成员时返回已存在的回执，保留原来源和时间。不同操作、错误证据、终态冲突或维护中返回明确错误。脚本只接受来自持有账本操作权的内部入口的授权。 |
| `inspect_hold`、`release`、`expire` | 复用 Redis TIME 和现有库存脚本。回执区分 RELEASE、EXPIRE 与 CONSUME，后两者通过对应 operation_type 证明。PG 调度扩展第 4.2 节中的竞争检查及操作归属。 |

### 4.4 Redis 回执丢失与重建证据

`rebuild_inventory --check` 只读检查操作归属、决策证据、库存快照及竞争终态。确认恢复沿用独占 Advisory Lock、双维护门、临时回放、原子发布和快照核验。验证可用库存等于该票种基准容量减去仍占库存的 HELD 与已 CONSUMED 数量。合法释放、过期各计一次归还，先按现有规则处理待核对的原始请求。

| 回执来源 | 必须保留的证据 |
| --- | --- |
| `REDIS_EXECUTION` | 在线 Lua 生成，包含 `operation_id`、预留身份、数量、截止线、原授权决策时间、`executed_at_ms`。恢复可原样保留仍可核验的原始回执。 |
| `POSTGRES_REBUILD` | 根据已提交的 PostgreSQL 授权或权威终态重建。包含 `operation_id`、同一 `original_operation_id`、`rebuilt_at_ms`、恢复批次引用及用于重建的授权信息。临时空间执行 Lua 产生的结果在发布前同样标为重建来源。原始执行时间无法证实时留空。 |

审计和人工核查分别展示授权采样、在线执行与重建时间。重建证明库存投影已按原授权恢复，原始在线执行事实仍须由原始回执或独立留存的证据证明。重放和普通重试都保留已存在回执的来源和时间。若部分证据仍在，先核验已有证据，禁止用重建覆盖矛盾证据。

| 持久状态与 Redis 证据 | 处理及开放条件 |
| --- | --- |
| DISPATCHING，完整 CONSUME 回执仍在 | 核对来源、操作 UUID、预留身份、数量、两条截止线、原决策时间和 ZSET 无成员。重建回执还须匹配原 UUID 与恢复批次证据。补 PG 原子确认。命令响应丢失适用此路径，stock 原值保留。 |
| DISPATCHING，Redis 仍是证据一致的 HELD | 原始请求、预留身份、分数及票种库存一致，且没有竞争终态时重发同一授权。Redis 回到旧快照时也须满足这些条件。授权使用原采样。 |
| 未确认消费遇到局部缺失，或任一状态有矛盾证据 | 预留哈希缺失而原请求、索引或 stock 仍在，索引和哈希互相矛盾，或出现其他终态时，由 `--check` 报告。V1 确认恢复对此类记录保持双维护门和原扣减，交人工核对。局部缺键不能触发全量回放。 |
| 已确认受影响库存命名空间全量丢失，PG 为 DISPATCHING | 在独占锁与双维护门下核验原请求账本、Order、Reservation、已提交授权和竞争意图。先按 HELD 计原扣减并排除普通到期，在临时态按原决策和 UUID 重放 CONSUME，库存增量为零。发布 POSTGRES_REBUILD 回执，核验快照并补 PG 确认。PG 证据不完整或仍有无法解释的残存数据时维持维护门。 |
| PG 已 APPLIED，Redis 回执或投影缺失 | 核验 APPLIED、CONSUMED、PAID 属于同一交易，授权字段完整，Redis 残存账本一致。构造带原 UUID 的 POSTGRES_REBUILD 回执，验证 ZSET 无成员。按 CONSUMED 原账仅扣一次，无需重执行消费。已确认的孤立回执缺失适用此分支，即使请求或 stock 仍存在。与 PG 矛盾的 stock、索引、请求与回执仍阻止开放维护门。 |

只有确认受影响数据范围及 PG 账本完整，才使用全量丢失分支。快照发布后 PG 确认失败，下次核对来源或重放同一授权。APPLIED 回执重建后，重复任务可核对已提交终态并退出。老账本中无操作证据的 CONSUMED 保留既有容量规则，仅凭枚举值无法确认新的支付。

## 5. 支付时序

### 5.1 正常支付

```mermaid
sequenceDiagram
    participant B as Outbox Dispatcher / Celery
    participant W as Payment Worker
    participant P as PostgreSQL
    participant R as Inventory Redis
    participant C as Provider
    B->>W: 投递 execute_payment_attempt(UUID)
    W->>P: 锁定 Reservation 和 Order，领取执行令牌
    W->>R: 读取 HELD、ZSET 和 Redis TIME
    W->>P: 核验首发闸门和精确换算，绑定账户，提交受理截止和发送标记
    Note over W,P: 释放事务、行锁和库存共享锁
    W->>C: create_payment(原账户、原 UUID、锁定条款、受理截止)
    C-->>W: 返回收款结果
    Note over W,C: Adapter 核验原账户、原 Key、锁定金额和币种
    W->>P: 独立提交收款证据与待处理项
    W->>P: 重读证据，同事务提交 SUCCEEDED 和 PREPARED
    W->>P: 取得库存共享 session 锁与相关行锁
    W->>R: 复核 HELD、ZSET 和 Redis TIME
    W->>P: 持锁在截止前采样，提交 DISPATCHING 与固定消费 UUID
    Note over W,P: 即使 COMMIT 跨过截止，最终提交的授权仍可用原 UUID 执行
    W->>P: 重新锁行并核对已提交授权
    W->>R: consume(固定 UUID 和原授权证据)
    R-->>W: CONSUMED，REDIS_EXECUTION，移除 ZSET，stock 原值
    W->>P: 原子提交 Reservation CONSUMED、Order PAID、意图 APPLIED
    W-->>B: 确认任务
```

### 5.2 超时、迟到成功与本地确认中断

```mermaid
sequenceDiagram
    participant W as 执行 Worker
    participant P as PostgreSQL
    participant R as Inventory Redis
    participant C as Provider
    participant Q as 对账 Worker / Beat
    W->>P: 提交可能发送标记
    W->>C: create_payment(原账户和原 UUID)
    C--xW: 响应丢失或网络超时
    W->>P: 写 UNKNOWN，或由租约接管补记
    Q->>P: 领取对账令牌
    opt 旧 Worker 后续收到并核验收款响应
        C-->>W: 迟到的可信收款结果
        W->>P: 只追加不可变观测，禁止回写业务状态
        Q->>P: 重读观测并关联原账户和原交易
    end
    opt 尚无足够的可信收款观测
        Q->>C: 在原账户按 UUID 或已知渠道单号查询
        C-->>Q: 原交易结果或查询异常
        Q->>P: 若得到可信收款结果，独立提交收款证据
    end
    alt 已有足够的可信收款观测
        Q->>P: 原子确认 SUCCEEDED 和 PREPARED，或接续既有意图
        alt 本地唯一约束或历史终态冲突
            Q->>P: 保留证据并登记待核查，阻止新支付
        else 本地确认成功
            alt 本地截止后首次核实成功且无授权，或过期/释放先胜出
                Note over P,C: 渠道可在截止前已收款，渠道时间不会补发授权
                Q->>P: 保留 SUCCEEDED，意图进入 COMPENSATION_REQUIRED
                Note over Q,R: 禁止消费或置 PAID，交人工退款或补偿
            else 仍有机会交付，或已有授权
                alt 两侧截止前采样且授权已提交
                    Q->>R: consume(同一授权，首次执行可以晚于截止)
                    R-->>Q: CONSUMED 回执
                    Q--xP: 确认事务未提交
                    Note over P,R: PG 仍为 DISPATCHING，Redis 可已有回执
                    Q->>R: 核验原回执，或按证据表恢复 POSTGRES_REBUILD 回执
                    Q->>P: 原子确认 CONSUMED、PAID 与 APPLIED
                else 授权条件暂无法确认
                    Q->>P: 保留 PREPARED 并调度复查
                end
            end
        end
    else 仍无足够的可信收款观测
        alt 可信终局未扣款
            Q->>P: 确认 FAILED，按现有规则处理订单
        else 渠道仍未决或结果未知
            Q->>P: 保留未决状态并设置下次查询时间
        end
    end
```

## 6. A–H 故障处置矩阵

| 场景 | PostgreSQL 持久状态 | Redis 库存状态 | Provider 资金事实 | 重试与恢复 | 人工介入 | 退款或补偿 |
| --- | --- | --- | --- | --- | --- | --- |
| **A. Provider 成功，consume 失败** | SUCCEEDED + PREPARED 表示尚无消费授权。SUCCEEDED + DISPATCHING 表示授权已提交。Order 尚未 PAID。 | HELD、不可读或写入结果不确定。 | 已确认收款。 | PREPARED 重核资格，超过截止且无授权时禁止发起消费。DISPATCHING 先查同 UUID 回执，证据完整时按原授权重试，Redis 证据缺失时走双门恢复。 | 证据矛盾、库存维护持续或恢复超过 SLA。 | PREPARED 且确定无法交付时进入补偿。DISPATCHING 在 V1 保持扣减与原授权，冻结并升级，禁止先退款。 |
| **B. Redis consume 成功，PG 提交失败** | SUCCEEDED + DISPATCHING。事务未提交时 Reservation 仍 HELD，Order 未 PAID。提交响应丢失时先重读意图与终态。 | CONSUMED，带固定 UUID 回执，ZSET 无该成员，stock 原值。 | 已确认收款。 | 按第 4.4 节核验原回执、确认全量丢失后重放，或在部分丢失时保持维护门。全量丢失重放或 APPLIED 回执缺失时，验证持久证据后发布 POSTGRES_REBUILD，保留同一 UUID，明确重建来源与时间。 | 仅在账本或回执冲突时介入。 | 合法消费恢复完成后关闭交付待办。 |
| **C. 本地首次可信确认在截止后** | 无已提交授权时，保留收款证据及 SUCCEEDED，成功意图进入 COMPENSATION_REQUIRED，Order 禁止转 PAID。仅实际过期才由原过期流程结清 Reservation。截止前采样且最终提交的授权仍有效。 | 若仅 Order 到期，HELD 继续走原预留时限。预留过期获胜时按原 EXPIRE 回执归还一次。已有有效授权时保留原扣减。 | Provider 可在截止前已经收款。渠道收款时间不授予消费权。Provider 仍未决时继续查证。 | 无授权时只用原 Key 查询或确认资金，禁止消费及发起新扣款。有授权时只执行或重放原 UUID。确证终局未扣款且实际预留已过期，符合条件时才结清 RECONCILING。 | 截止后确认收款且无授权、长期未知或证据矛盾。 | 无授权的可信收款交人工退款或补偿。已有授权的异常沿用冻结规则。 |
| **D. Provider 成功，但 Reservation 已释放** | 独立提交原交易的收款证据，再确认本地支付状态。若历史唯一约束或终态阻止确认，原证据进入人工队列，阻止新支付。保留原订单、替代订单和原 ReleaseIntent。 | RELEASED，复核原回执及库存。 | 已确认收款，可能来自历史冲突。 | 只查询和核对原交易归属及交付证据。释放终态禁止消费。 | 需要核实原交易、替代订单及实际交付。 | 经核查无法交付时进入补偿，使用独立退款账本。 |
| **E. Worker 崩溃** | 无发送标记时只有执行租约。有标记而无结果时为可能已发送。资金结果和消费授权已提交时，各自由账本继续推进。 | 取决于崩溃点，从 HELD 到可核验的 CONSUMED。 | 可信新尝试无标记时未获发放权限，历史记录若证据不足则待查。有标记则待查。 | Beat 接管过期租约。可信的未发送尝试重新验证资格后可首次发送。有标记则走 UNKNOWN/查询，扫描拾回已提交的收款观测。有消费授权则续办原 UUID。 | 渠道无法查询或库存证据互相矛盾。 | 无消费授权且确定无法交付时可进入补偿。已有授权适用 V1 冻结规则。 |
| **F. Provider 请求超时** | UNKNOWN，保留发送标记和原尝试名额。租约期限、回退计数与结果独立。 | 库存按原时限运行，允许合法到期。 | 可能已扣款，迟到但经核验的响应仍保留。 | 使用原账户与 UUID 对账，接管者处理已入库观测。重试用有界退避。普通未找到也保持 UNKNOWN。 | 超过核查 SLA 或渠道可查询窗口。 | 只有收款和无法交付均确认后才进入补偿。 |
| **G. Provider 查询接口暂不可用** | 保留 PENDING/UNKNOWN，写安全错误码、查询次数和下次时间。证据不足时可转 UNKNOWN。 | 沿用库存生命周期和已有授权。 | 本次无法核实。 | 重试查询，指数退避并加抖动。超出 SLA 告警，持久记录仍可恢复。 | 延迟超过 SLA、凭证配置持续错误或结果相互矛盾。 | 等待资金及交付事实。 |
| **H. 两个 Worker 同时处理** | 领取受 PG 行锁及有效令牌保护，后续回写必须满足令牌和当前状态。成功意图一对一。 | 单一消费授权，重复同 UUID 返回原回执。 | 渠道按原 Key 防止重叠网络调用产生第二次扣款。 | 重投退出或接续持久状态。旧 Worker 只可追加已验证的不可变观测，受栅栏保护的业务写入被拒绝。当前持有人处理观测，必要时查询原渠道账户。 | 渠道违反幂等合同或返回冲突结果。 | 正常重复消息只触发协调，无额外退款动作。 |

仅 Order 付款窗口结束时停止新发送授权和新的消费决策，Reservation 保持原库存时限。截止前有效采样且最终提交的消费授权仍可使用同 UUID 执行。RECONCILING 结清为 EXPIRED 还需要确认实际 Reservation 已过期、没有消费授权，且该 Reservation 上已无其他非失败支付。任何新号重试继续由现有支付创建资格控制。

## 7. Worker 调度与变更清单

### 7.1 执行队列和恢复扫描

- 由现有 Celery app 在 `payments/tasks.py` 注册显式任务名 `payments.execute_payment_attempt`，载荷只含 PaymentAttempt UUID。专用 Worker 显式订阅 `payment_execution`。先验收任务注册、路由和消费恢复，再启用 Outbox 调度。首次发送闸门与查询、库存确认分开。关闭后停止发放权限，已发放权限按停机排空规则处理。
- 以持久状态决定完成和重投。执行任务通过验收后可用 `acks_late`。是否启用 `reject_on_worker_lost` 依靠故障测试及重投风暴控制确定。Redis visibility timeout 需与有界任务耗时及共享 Broker 配置匹配。Broker 可重复或丢失消息，对账时间保存在 PostgreSQL。 [Celery 任务确认与 Worker 丢失](https://docs.celeryq.dev/en/v5.6.3/userguide/tasks.html) · [Celery Redis 可见性超时](https://docs.celeryq.dev/en/v5.6.3/getting-started/backends-and-brokers/redis.html)
- Beat 有界扫描过期的执行租约和到期的 PENDING/UNKNOWN 对账。已写发送标记且无结果的过期执行租约转 UNKNOWN。到期查询可重复发同一个 UUID，由接收方领令牌。采用退避、抖动和有限批次，关注最长滞留、领取/回写失败和 SLA。Beat 发布失败后，候选仍在 PostgreSQL 可见。
- 发现长期 PUBLISHED 且没有执行进展的初始消息时，可持业务锁检查 PaymentAttempt 仍允许首次执行、无活跃租约且无发送标记，再对同一 Outbox 行条件重置为 PENDING。保留旧 `published_at` 供诊断。旧消息若迟到仍由 Worker 资格与令牌检查处理。缺原始 Outbox 或发送历史不明的旧记录单列人工检查。
- 未处理的收款观测独立进入扫描，即使提交证据的 Worker 租约已失效或 Broker 消息已丢失。领取有效业务所有权后才可关联及推进。
- 到期的 PREPARED/DISPATCHING 成功意图独立进入扫描，避免 PaymentAttempt 已经 SUCCEEDED 后库存工作被跳过。优先完成原消费授权。矛盾证据告警并暂停该意图，不盲目清空租约、释放库存或新建授权。

### 7.2 首次发送关闭与在途排空

1. **关闭权限发放。** 所有 Worker 在提交首次发送标记前，按业务锁顺序取 PostgreSQL 控制行共享锁并检查闸门。关闭操作只锁控制行，提交后任何新事务都无法发放权限。关闭时刻与已提交发送标记及受理窗口可供查询。Beat/Worker 的环境开关用于启停调度，已部署版本均须遵守这道持久闸门。
2. **识别迟到请求。** 已持有权限的旧 Worker 可能在最后一次本地检查后暂停，并于关闸后醒来。渠道仍可在原账户与原截止窗口内受理。若渠道提供可信的请求撤销，记录确认结果。否则保留已发放权限对应的未决尝试，保持查询和库存确认流转。旧租约的本地回写继续按令牌拒绝。
3. **区分发放关闭、受理排空和资金结清。** 闸门关闭提交后即可报告权限发放已关闭。只有所有已发放窗口在渠道侧确认关闭或撤销，计入已验证的时钟容差后，才可宣布受理排空。资金待办还要独立核实终局结果，期间保持原账户可访问并继续对账。回退前同时核对仍可发生的库存消费、退款待办及新旧版本的回执兼容性。

### 7.3 数据模型与迁移提案

| 前置顺序 | 变更 | 关键约束和兼容处理 |
| --- | --- | --- |
| **M1 执行证据与首发闸门** | 新建渠道账户身份表和独立 PG 首发控制行。PaymentAttempt 新增 nullable UUID `dispatch_lease_token`、`reconciliation_lease_token`，账户外键 `provider_account_ref`，首次发送标记、渠道受理截止、发送金额表示与精确转换版本。 | 租约字段配对且两种租约互斥。账户身份不可变，尝试的账户绑定及首次发送参数只写一次。按第 3.1 节审计历史数据、替换渠道单号唯一索引，保留旧状态机和渠道单号不可变保护。 |
| **M2 收款证据与消费账本** | 新建规范化收款证据、不可变收款观测及独立的证据处理记录。新建 PaymentSuccessIntent，独立 UUID 主键，PaymentAttempt 一对一且 PROTECT，保存 Order、Reservation、证据关联、状态及授权字段。可空 `consume_operation_id` 在授权时首次赋值，作为 Lua 操作 UUID。 | 按第 7.4 节部署数据库保护。为消费涉及的 Attempt、Order 和 Reservation 加入提交时双向校验，并为 RELEASE/EXPIRE 加入同一 Reservation 锁下的授权归属检查。未结清的收款观测须在创建新尝试及首次发送授权时阻断冲突业务。 |
| **M3 补偿处置与运维追踪** | COMPENSATION_REQUIRED 与收款异常队列承载人工核查、处理人、退款终态或后续账本引用。独立退款账本及撤销消费授权由后续批准。 | 按原账户和实际收款去重。V1 已有授权的异常冻结并升级，未曾授权且确认无法交付的收款可进入人工补偿。保留原业务和库存证据。 |

先引入可空字段并盘点现有数据，再启用约束与消费者。迁移前审计历史 PAID、CONSUMED 与渠道单号绑定。存量未纳入该消费协议的终态保留原账本，禁止凭空生成授权、收款证据或原始回执。新的 V1 支付写入与恢复统一受下列约束保护。已有 PaymentDispatchOutbox 模型和消息契约沿用。M2 故障路径与恢复能力通过验收前，真实扣款保持关闭。线上出现 CONSUME 证据后，回退须完成第 7.2 节的排空核对，并确认旧版本能识别其余证据或已安全隔离。

### 7.4 PostgreSQL 约束清单

| 数据库机制 | 强制规则 |
| --- | --- |
| 账户键与支付单号部分唯一索引 | 账户自然键 `UNIQUE (provider, environment, merchant_account_key)`。PaymentAttempt 的复合账户外键校验 provider 一致。`CHECK (provider_payment_id IS NULL OR provider_account_ref IS NOT NULL)` 配合 `UNIQUE (provider_account_ref, provider_payment_id) WHERE provider_payment_id IS NOT NULL` 补齐作用域。 |
| 收款证据 UNIQUE 与观测保护 | 规范收款证据按 `(provider_account_ref, provider_collection_id)` 唯一。相同内容观测在该账户内去重。可信观测及规范证据禁止 UPDATE/DELETE，关联处理状态另表记录。同一实际收款证据最多关联一个成功意图。到人工队列的冲突仍可追加独立观测。 |
| 成功意图复合外键 | 输入引用 `(payment_attempt_id, order_id, reservation_id)` 必须匹配 PaymentAttempt 的 `(id, order_id, reservation_id)`，以对应的非部分 UNIQUE 支撑。沿用 Attempt 对 Order、Reservation 的既有复合约束。意图与证据的原账户、原 Key、金额币种需在确认事务核对，跨行约束由提交时触发器验证。 |
| 成功意图 CHECK | 状态只允许矩阵中的四种。PREPARED、COMPENSATION_REQUIRED 的授权字段必须全空。DISPATCHING、APPLIED 的授权字段必须齐全，包括 `consume_operation_id`、预留条款、两条截止线、两侧决策采样及授权事务标识。金额、数量和时间使用明确的非空条件，且两侧有效样本均严格早于两条截止。CHECK 只验证本行。 |
| 唯一消费授权 | `UNIQUE (payment_attempt_id)` 保证一笔尝试仅一个意图。`UNIQUE (consume_operation_id) WHERE consume_operation_id IS NOT NULL` 保证操作 UUID 唯一。`UNIQUE (reservation_id) WHERE status IN ('DISPATCHING', 'APPLIED')` 防止同一 Reservation 存在两个有效授权，已 APPLIED 继续占用名额。 |
| 成功意图 BEFORE 触发器 | INSERT 只接收 PREPARED。UPDATE 强制第 4.1 节矩阵，身份和证据关联写入后不可变。仅 PREPARED → DISPATCHING 可写入完整授权，由触发器以 `pg_current_xact_id()` 记录授权事务 ID，后续所有授权字段保持原值。APPLIED 触发器拒绝与授权事务 ID 相同的当前事务。独立的 `BEFORE UPDATE OF status` 可强制显式状态写入矩阵，普通元数据更新可省略 status。DELETE 拒绝删除受保护账本行，避免撤销授权或释放唯一名额。 |
| 跨账本延迟约束触发器 | 在 PaymentSuccessIntent、PaymentAttempt、Order、Reservation 建立 `AFTER ROW`、`DEFERRABLE INITIALLY DEFERRED` 约束触发器，在提交时重读相关账本的最终状态，避免把触发事件携带的中间行值当成最终值。匹配意图必须关联原尝试的可信收款证据，且 Attempt 为 SUCCEEDED。APPLIED 必须同时有同一 Reservation CONSUMED 和同一 Order PAID、`paid_at IS NOT NULL`。对纳入 V1 的支付，反向验证 Order 新置 PAID 或 Reservation 因支付新置 CONSUMED 时已有对应 APPLIED。DISPATCHING 保持原 HELD 和未付款 PENDING_PAYMENT，禁止过期或释放提交。持原 Reservation 行锁串行化授权、业务终态写入与冲突检查。 |

线上写入协议先提交 DISPATCHING，再执行并核验外部回执，随后在一个 PostgreSQL 事务完成三项终态。延迟约束允许三项写入在事务内按锁顺序完成，并拒绝任意拆分提交或后续破坏组合。SQL CHECK 无法验证跨行数据或 Redis 执行，部分索引只负责唯一性。Redis 回执通过库存协调与恢复核验。应用数据库角色无权禁用触发器、TRUNCATE 这些账本或改 DDL。 [PostgreSQL CHECK、UNIQUE 和外键](https://www.postgresql.org/docs/17/ddl-constraints.html) · [PostgreSQL 约束触发器](https://www.postgresql.org/docs/17/sql-createtrigger.html) · [PostgreSQL 部分索引](https://www.postgresql.org/docs/17/indexes-partial.html) · [PostgreSQL 事务 ID](https://www.postgresql.org/docs/17/functions-info.html#FUNCTIONS-PG-SNAPSHOT)

### 7.5 Redis 变更清单

新增可重放的 `consume`。复用 `inspect_hold` 的 TIME/索引证据、现有门与 namespace 检查。重建和审计扩展对 `operation_type=CONSUME` 的识别，按第 4.4 节记录和验证回执来源。保留 `reserve`、`release`、`expire` 对 stock、ZSET 和原请求结果的现有契约。

## 8. 分阶段实现与验收

| 阶段 | 实施范围 | 验收标准 |
| --- | --- | --- |
| **2C.1 执行基础及 Adapter 合同** | M1、注册任务、短事务领取失效租约、原账户绑定、首次发送标记、渠道截止与 Provider Emulator Adapter。 | 用独立 PG 连接与真实 Redis Broker 验证双 Worker、旧令牌业务写入被拒、Provider I/O 在事务外、同账户同 UUID 去重。注入发送标记前后中断及超时。切换默认商户后仍用原账户查询。暂停旧 Worker、关闭闸门后再唤醒，确认无新权限，原权限可追踪，原受理截止后渠道拒绝首发。验证同一支付单号在同账户并发冲突、不同账户及环境可共存。用合成规则覆盖零位、两位、三位币种精确换算，并拒绝不支持币种、超精度、不满足增量及越界金额。拒绝时不得写发送标记或产生渠道调用。 |
| **2C.2 收款证据、消费与库存恢复** | M2 独立收款证据、成功意图、授权、Lua、重建和证据检查扩展。 | 注入失效租约迟到成功、证据提交后崩溃、另一笔 SUCCEEDED 占位及同账户单号冲突。旧 Worker 仅追加一次有效观测，无法修改状态、租约或账本。当前持有人拾回观测，无合法归属时保留冲突证据并阻断新尝试。以 ORM、QuerySet.update、原生 SQL 验证全部初始状态和矩阵组合、授权 UUID 及字段不可变、复合外键、两连接竞争授权、同事务授予授权并确认 APPLIED 被拒，业务终态拆分提交与后续逆改被拒。 |
| **2C.3 调度、对账与人工补偿** | PUBLISHED 丢失拾回、收款观测扫描、旧租约接管、定时查询、发送排空及补偿队列。 | 注入 Broker 丢消息、查询不可用和普通未找到，保持 UNKNOWN 可恢复。验证关闸后已发放的请求仍可能被受理，权限关闭、受理排空和资金结清分别计量。重放迟到成功观测不新建补偿，原订单、替代订单和原释放回执保持原账。有授权的异常不会进入退款待办，库存扣减持续保留。 |
| **2C.4 集成演练与启用验收** | 隔离环境的 Beat、专用 Worker、Dispatcher、真实 PG/Redis 与 Provider Emulator，真实扣款开关继续关闭。 | 端到端通过 A–H，独立追溯账本、收款、库存回执及补偿。验证迁移正反向、旧数据、历史冲突审计、两道维护门、故障注入及全量业务回归。第 9.2 节的渠道能力与所有前置验收通过后，提交人工启用申请。 |

### 截止线与恢复专项验收

| 故障注入 | 预期结果 |
| --- | --- |
| 渠道在截止前已收款，成功响应或查询结果在截止后才核验，无已提交授权 | 固化原收款时间与本地核验时间，确认 SUCCEEDED 和 COMPENSATION_REQUIRED。断言无 consume 调用、无 CONSUME 回执、无 PAID、无新增 `paid_at`，只有一个人工补偿待办。覆盖 Order 先到期而 Redis 仍 HELD、预留已 EXPIRED、预留已 RELEASED。现有终态和库存数量保持正确。 |
| 锁内有效采样在两条截止前，PG COMMIT 跨截止，首次 consume 也在截止后 | 已提交授权获胜。并发过期、释放及库存重建核对该授权后保留原扣减。首次执行及重放只接受原 UUID，最终三项状态共同提交，无额外归还。 |
| 拿锁后已到截止、任一采样等于截止、采样后回滚或 COMMIT 响应丢失 | 无已提交授权时禁止 consume，重新评估须重新采样。COMMIT 响应丢失时分别覆盖确认已提交与未提交。前者只推进原 UUID，后者在截止后进入无授权补偿。 |
| Redis 写成功但 PG 确认失败、局部缺失、全量丢失及 APPLIED 回执缺失 | 核验仍存在的原始回执与执行时间。局部未决丢失及矛盾证据保留双门。全量丢失按原授权重放，APPLIED 回执缺失按权威账本重建，两者均记录 POSTGRES_REBUILD、原 UUID、批次与重建时间，不虚构在线执行时间。逐阶段验证 stock、ZSET、原请求与三项 PG 终态。 |


## 9. 人工裁决与渠道启用条件

### 9.1 已确定的裁决与待审事项

1. **截止裁决已确认。** 本地库存截止优先。截止后才获得可信收款且无已提交授权时保留收款并人工补偿。截止前有效采样且最终提交的授权沿原 UUID 继续执行。实现前确认 Redis/PG 允许时钟偏差、授权样本最大年龄、渠道时钟容差和监控阈值。
2. **账本拟采用数据库级保护。** 渠道单号按稳定账户身份唯一，独立收款观测可在旧 Worker 租约失效后追加。成功意图按第 4.1 节矩阵和第 7.4 节约束推进。需要人工审查历史账户回填与 V1 终态约束覆盖的迁移方案。
3. **V1 补偿边界。** 已授权异常冻结并升级，无授权且确定无法交付的收款进入人工待办。待批准自动退款范围、人工待办权限、证据保存周期，以及未来是否引入带 Redis 栅栏的撤销协议。
4. **恢复 SLA 与维护范围。** 确定 UNKNOWN、待处理收款、长期消费冻结的告警窗口与负责人，以及认定 Redis 库存命名空间全量丢失所需证据。重建回执来源必须独立可审计。

### 9.2 Adapter 启用前须验证的真实渠道合同

| 验证项 | 需要的渠道证据 |
| --- | --- |
| 账户与 ID 命名空间 | 渠道文档和隔离验证能确认 provider、环境、商户及子账户范围，支付单号和实际收款 ID 的稳定性、作用域及一对一关系。确认多笔及部分 capture 的标识规则，避免把两笔钱合成一条证据。 |
| 幂等与查询 | 验证原账户和 UUID 的幂等范围、并发及迟到重放、参数变化拒绝、保留时限、按原 Key 找回单号、查询一致性，以及何时可获得终局未扣款证明。V1 可能已发送后默认只查询，同 Key 重发单独审批。 |
| 受理截止与收款终态 | 验证渠道能在受理端执行原绝对截止、时钟容差、撤销确认和排空语义。确认如何区分受理、授权、实际收款与终局未扣款，并可信核对响应来源及收款时间。Provider 收款时间用于审计。 |
| 金额、币种与补偿 | 逐账户验证支持币种、单位、精度、最小额、增量、上限与 API 表示，确认回复和查询可按同一规则逆换算。若批准退款，另行验证退款作用域、幂等、金额规则及终态查询。 |

未经证实的渠道能力不得作为执行或补偿判断前提。渠道合同或证据不足时保持首次扣款关闭，已存在的未决记录沿原账户查询并升级人工。
