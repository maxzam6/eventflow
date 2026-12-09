# Payment Execution Engine 架构评审

**Stage 2C.0-R1.2 — Awaiting Independent Review**。待 Max 与独立架构审查。基线为 `feat/authenticated-admission-v2` 的 `de9d008a84b917173fa1b2e07aa192b71e22896a`。新模型、任务和 Lua 操作均为后续实施项。

**Stage 2C.1-R2.1 本机实现状态，待独立审查。** 下文保留 R1.2 已签核的截止裁决、库存隔离、确认与补偿规则。R2 已落地的例外是第 7.1 节的 Emulator 专用最小恢复和权限隔离。第 4 节的正式收款确认、库存消费及退款仍为后续阶段。

## 1. 沿用现有系统边界

| 组件 | 现状与执行阶段的缺口 |
| --- | --- |
| PaymentAttempt | UUID、锁定金额币种、Order/Reservation 复合外键及状态机已有数据库保护。服务在库存共享锁下检查两条截止线，并原子创建尝试和 Outbox。执行及对账租约已有截止字段，缺少所有权令牌、不可变的渠道账户绑定及可能已发送的持久标记。 |
| Outbox | `SKIP LOCKED`、发布租约和 Token 继续负责 Broker 投递。`PUBLISHED` 记录 Broker 接受消息。R2 另在同一扫描中拾回符合资格的 Emulator PUBLISHED 任务，PostgreSQL 保存恢复时间和租约。 |
| Order | 同一 Reservation 的非 FAILED 尝试阻止取消和替换。实际预留过期后，仍有未解决或成功支付的待付款订单进入 RECONCILING。活动订单唯一约束覆盖 PENDING_PAYMENT、RECONCILING、PAID 及 `paid_at IS NOT NULL`。 |
| Redis 库存 | Lua 已支持预留、释放、过期及检查。`CONSUMED` 是已有终态，重建已将它计入扣减量。现有回执审计识别 RELEASE / EXPIRE，后续须加入带操作 ID 的消费证据，沿用 Advisory Lock、双维护门、临时回放和快照验证。 |

基线定位见 [PaymentAttempt 模型](../payments/models.py)、[支付创建服务](../payments/services.py)、[Dispatcher](../payments/dispatcher.py)、[任务注册](../payments/tasks.py)、[订单模型](../orders/models.py)、[订单服务](../orders/services.py)、[释放与过期](../orders/release_intents.py)、[库存模型](../inventory/models.py)、[库存 Lua](../inventory/reservations.lua)、[库存锁](../inventory/coordination.py)、[库存恢复](../inventory/recovery.py)及 [Outbox 运维说明](PAYMENT_OUTBOX.md)。

渠道负责提供资金结果。PostgreSQL 保存核验后的资金证据、库存操作授权及持久化消费回执核验记录。Redis 执行库存投影。Celery 运送可重复的执行信号。

**核心不变量。** 渠道确认收款后先独立持久化资金证据。足额且可关联的证据经领域核验后，将 `PaymentAttempt.SUCCEEDED` 和成功意图作为同一业务事务提交。取得并核验原消费 UUID 对应的回执后，才能在同一 PostgreSQL 事务固化回执核验记录，将成功意图转为 APPLIED、Reservation 转为 CONSUMED、Order 转为 PAID 并填写 `paid_at`。已经 RELEASED 或 EXPIRED 的 Reservation 保持终态。

**已确认的业务裁决。** 库存截止线优先于渠道收款时间。即使 Provider 在截止前已收款，只要本地首次取得可信成功结果时任一截止线已到，且没有已提交的消费授权，就保存收款证据，将可正常关联的 PaymentAttempt 确认为 SUCCEEDED，成功意图进入 COMPENSATION_REQUIRED。冻结该笔交付，不消费 Reservation，不将 Order 标为 PAID，交人工退款或补偿。在 Reservation 行锁内完成截止前有效采样且最终提交的消费授权继续有效，可在截止后首次执行或重放原消费 UUID。历史账本冲突按第 4.1 节保留证据并升级。

## 2. PaymentAttempt 状态机与执行租约

| 当前 | 数据库允许的下一状态 | 服务规则 |
| --- | --- | --- |
| 新建 | DISPATCHING | 保留现有 INSERT 资格检查、Reservation 锁、历史失败及尝试编号约束。 |
| DISPATCHING | DISPATCHING、PENDING、UNKNOWN、SUCCEEDED、FAILED | 领取时可保持原状态。渠道已受理且处理中进入 PENDING，可能已发送且结果不明进入 UNKNOWN。渠道确认收款进入 SUCCEEDED。可信的终局未扣款，或能证明全局从未发出请求，才进入 FAILED。 |
| PENDING | PENDING、UNKNOWN、SUCCEEDED、FAILED | 查询显示仍处理中可保留 PENDING。查询超时、结果矛盾或无法核实时进入 UNKNOWN。仅可信资金终态可终结。 |
| UNKNOWN | UNKNOWN、PENDING、SUCCEEDED、FAILED | 保持可调度对账。可信的处理中结果可转 PENDING。终结要求可信资金证据。 |
| SUCCEEDED | SUCCEEDED | 重复投递只推进已有成功意图或补偿交接，沿用唯一收款证据归属。退款或冲正另记资金动作。 |
| FAILED | FAILED | 旧消息退出。创建下一次支付尝试仍由现有服务按编号与资格规则处理。 |

矩阵之外的转换均禁止，包括 PENDING/UNKNOWN 回到 DISPATCHING、终态间互转和任何非 DISPATCHING 的初始状态。保留 `payment_attempt_status_transition` 触发器、终态时间字段 CHECK、身份和条款不可变、渠道单号写一次及删除保护。现有唯一约束限制每订单的尝试号、每 Reservation 的未决及成功尝试，以及现阶段按 provider 限制支付单号的唯一约束。M1 将支付单号唯一性迁移到第 3.1 节的渠道账户作用域。受信任入口核验渠道证据的真实性。PostgreSQL 按第 7.4 节约束已持久化的证据归属和业务终态组合。 [状态触发器](../payments/migrations/0003_require_dispatching_initial_status.py) · [INSERT 资格触发器](../payments/migrations/0005_payment_attempt_lifecycle.py)

**基线触发器核对。** `payment_attempt_write_guard` 已覆盖 `BEFORE INSERT OR UPDATE`。目前 UPDATE 保护尝试身份、锁定金额币种、首次赋值后的渠道单号及状态转换。INSERT 强制初始 DISPATCHING，核验事务隔离级别及库存维护状态，锁定 Reservation 和 Order，校验归属、未付款、HELD、两条截止、释放或派发中过期冲突、前序尝试及尝试编号。独立的 AFTER INSERT 校验金额币种与 Order 一致。当前模型有派发租约截止字段，尚无账户绑定和首发字段组，也没有受控首发授权写入口。 [触发器定义](../payments/migrations/0001_initial.py#L52) · [更新及初始状态保护](../payments/migrations/0003_require_dispatching_initial_status.py#L5) · [现行 INSERT 资格保护](../payments/migrations/0005_payment_attempt_lifecycle.py#L17) · [现有模型](../payments/models.py#L24)

### 领取、发送与接管

1. 任务仅携带 PaymentAttempt UUID。写操作先取现有库存共享 Advisory Lock，再按 Reservation → Order → OrderReleaseIntent → ReservationExpiryIntent（需要时）→ PaymentAttempt → 收款证据处理行 → PaymentSuccessIntent → Outbox（需要时）的顺序取锁。独立路径可跳过无关行。所有读写使用同一个数据库 alias。
2. 首次执行使用 `dispatch_lease_until` 和新 `dispatch_lease_token`。对账使用 `reconciliation_lease_until` 和新 `reconciliation_lease_token`。同一尝试只允许一种活跃租约。数据库时间决定到期。重复消息见有效租约便退出，只有领取成功者增加对应计数。
3. 首次发送前，在锁内重新核验 Order 仍为未付款 PENDING_PAYMENT、Reservation 为真实 HELD、Redis ZSET 及身份正确、维护门开放、无竞争释放/过期意图。PG 使用 `clock_timestamp()` 检查订单截止线，Redis TIME 检查预留截止线。通过受控首次发送授权入口在同一事务校验首次发送闸门、有效令牌及渠道账户，同时提交只写一次的 `provider_dispatch_started_at`、渠道受理截止时间、规范化发送金额、发送币种与转换版本，再释放事务和锁。标记表示**可能已经发送**，包含写入标记后请求发出前中断。只有能证明该尝试从未获准发送且资格已终局失效时，才可用 `LOCAL_NOT_SENT_*` 终结。关闭发送闸门本身不触发终结。
4. Provider I/O 在所有 PostgreSQL 事务及库存锁之外，配置连接和请求超时。回写时重新取得所需业务锁，校验 `attempt_id + 允许的当前状态 + lease_token + lease_until > 数据库当前时间`，并更新 `updated_at`。失效令牌禁止更新尝试状态、渠道单号、租约、调度及关联账本。经过核验的迟到收款响应仍可独立追加证据，新所有者重读该证据并按需通过原账户查询，再推进状态。
5. 执行租约过期后，可信的未发送尝试可重新领取首次发送，仍需通过资格检查。新流程下未提交发送标记是依据，历史尝试须先核查。有标记但结果未保存则转 UNKNOWN 并查询。渠道成功已持久化时从成功意图续办。进程在最后一次本地检查后可能暂停，令牌只防本地旧写，渠道受理截止与同 Key 幂等负责外部重叠调用。

## 3. Provider Adapter 合同

| 接口或结果 | 约定 |
| --- | --- |
| `create_payment(idempotency_key, amount, currency, acceptance_deadline)` | `idempotency_key` 永远等于 PaymentAttempt UUID。只使用已绑定的渠道账户、已固定的发送金额、币种、转换版本及已提交的受理截止。渠道须按原作用域与 Key 对并发及重放去重，并拒绝条款变化。 |
| `query_payment(idempotency_key, provider_payment_id=None)` | 允许在原账户按原 UUID 重复查询，使用原始条款核验结果。渠道单号已知时使用该单号并核对关联。首次回包丢失时须能按原 Key 找回交易，或有同等可靠的查询关联。 |
| `provider_payment_id` | 从可信结果首次赋值，之后保持不变。校验原 Key、渠道账户及条款，并执行第 3.1 节的冲突规则。 |
| `definitive_success` | 渠道确认已完成一笔实际收款，且该收款可唯一关联原账户、原 Key、锁定金额和币种。V1 按第 3.1 节判定单笔足额收款。授权、受理和排队保留为未决结果。 |
| `definitive_failure` | 渠道提供可依赖的终局未扣款结论，并保证迟到请求无法改变该 Key 的结论。查询范围须覆盖原账户、原 Key 及原受理窗口。仅有封闭的终局无交易证明才可将未找到当作失败。 |
| `pending` / `unknown_result` | 可信的处理中状态为 pending。超时、普通未找到、认证错误、查询不可用、条款不符或结果矛盾为未知。保存规范化结果、证据引用及安全错误码。 |

### 3.1 渠道账户身份、支付单号与收款去重

`provider_account_ref` 为指向 PostgreSQL 渠道账户身份行的稳定外键。身份行的不可变自然键为 `(provider, environment, merchant_account_key)`，三列均非空并建 UNIQUE。生产与测试环境分别建立身份。只有 Adapter 证明实际 ID 命名空间还受子商户等维度约束，才将该维度纳入规范化的商户账户键。账户记录使用 `UNIQUE (id, provider)`，PaymentAttempt 以 `(provider_account_ref, provider)` 复合外键验证渠道一致。路由别名、版本和凭据轮换可变，既有尝试的账户绑定与作用域保持不变。首次发送、查询、终局失败判定、获批的同 Key 重发和退款均使用原账户。旧账户无法访问或返回越域结果时，保留未决状态并升级核查。

- PaymentAttempt 使用 PostgreSQL 部分唯一索引 `UNIQUE (provider_account_ref, provider_payment_id) WHERE provider_payment_id IS NOT NULL`。启用时加 CHECK，要求已有支付单号的行具备可信账户绑定。两个不同账户（含不同环境）允许同一个支付单号。账户内的同一渠道单号只能归属一个尝试，并发绑定由数据库唯一性裁决。
- 规范收款证据以 `UNIQUE (provider_account_ref, provider_collection_id)` 去重，两个键均为 `NOT NULL`。Adapter 按原渠道账户的已验证合同检查原始 ID 类型、长度、字符集及命名空间。空串、首尾空白及任意位置控制字符一律拒绝，数据库 CHECK 执行相同的通用下限。渠道专属格式由 Adapter 校验，禁止假设各渠道格式相同。V1 默认按已验证原值保存，禁止通过 trim、大小写折叠、Unicode 归一化或替换字符把无效值变成另一有效 ID。只有合同明确保证等价的映射才可在原始值验证通过后使用，且结果也须通过数据库通用规则。不可变观测保存原始标识、规范标识或拒绝结果，以及适用的 Adapter 规则版本。仅当渠道合同证明支付单号与单笔实际收款一一对应时，才可用支付单号作收款键。部分或多笔 capture 的渠道必须逐笔保存可核验的实际收款 ID。
- V1 一个成功意图只关联一份规范收款证据，使用 `PaymentSuccessIntent.collection_evidence_id NOT NULL UNIQUE` 和指向规范收款证据的外键。一笔证据可重复观测与重放，归属只写一次。确认前必须匹配 Attempt 的绑定账户、原 Key（Attempt UUID）、精确锁定金额及币种。V1 只在渠道证据明确支持单笔足额收款时自动确认。发现同一尝试存在多笔 capture 时，即使合计等于锁定金额，或其中一笔已单独足额，也保存各笔事实和观测并交人工核查。若成功意图已 APPLIED 后才发现额外收款，仅追加证据并升级人工，保留已确认的消费和原收款归属。缺少可信实际收款 ID 时仅保留待核查观测，禁止生成替代 ID 充当规范证据。未来若支持多 capture，使用独立的意图与收款证据关联表，并对关联表的证据外键施加全局 UNIQUE，确保每笔实际收款至多属于一个意图。
- 同账户支付单号被不同尝试认领，或同一收款键出现跨订单、跨尝试或条款冲突时，保留原绑定与规范证据，另追加不可变冲突观测。并发争用由数据库唯一性裁决。失败方业务确认回滚，观测保留并登记人工核查，禁止用同一证据自动确认第二个订单、自动重新归属或重复补偿。每笔独立资金事实仍按收款键落库，观测保留原 Key、单号、收款键及条款差异。不同账户中的同值各自记账。
- M1 先盘点现有渠道单号并回填有可信来源的账户身份，保留原 `(provider, provider_payment_id)` 约束直到替代索引生效、兼容写入方已切换。无法确认历史作用域的记录保留原证据并阻止切换，禁止默认归入当前账户。若切换后已产生跨账户同值，恢复旧索引前需先审计回滚兼容性。

**账户绑定与首发写一次。** `provider_account_ref` 从空首次绑定后禁止替换或清空。创建尝试时可预绑定账户，首发字段组在 INSERT 上必须全空，初始 DISPATCHING 不授予发送权限。首次写入只允许由受控的执行 Dispatcher 授权路径在 UPDATE 上完成，可在同一事务绑定账户或沿用预绑定账户。现有 Outbox Dispatcher 继续只投递消息。首发组由 `provider_dispatch_started_at`、`provider_acceptance_deadline`、`provider_dispatch_amount`、`provider_dispatch_currency`、`provider_conversion_version` 组成。首次写入标记时整组原子固定，标记及各条款此后不得修改或清空。已有发送标记代表可能发出，禁止切换商户账户。后续查询、终局核验和获批重发使用原账户、原 Attempt UUID、原截止及原条款；默认商户、路由或凭证配置变更不改变其归属。第 7.4 节区分本行 CHECK 和 `payments_guard_attempt_write()` 的 OLD/NEW 检查。

### 3.2 金额与币种的精确表示

基线 `de9d008` 的 `Order.amount` 和 `PaymentAttempt.amount` 均为 `DecimalField(max_digits=36, decimal_places=3)`。V1 锁定金额最多三位小数，PaymentAttempt 从锁定 Order 保存不可变的十进制金额和币种。更高精度的渠道能力须先迁移两个数据库模型及其口径，再单独启用。Adapter 对每个账户及币种维护版本化的支持表，明确 API 采用整数最小单位或十进制字符串、每币种及渠道的最小货币单位、有效小数位、最小可收金额、最小增量与允许范围。币种本身的惯例不能替代渠道合同。

- 整数接口使用精确十进制运算计算 `amount × 10^e`，其中 `e` 为该账户和币种的渠道单位指数。只有结果为整数、满足增量及范围、逆换算精确等于锁定金额时才可发送。十进制字符串接口同样按渠道允许的精度和形式序列化，解析后必须精确等值。禁止二进制浮点与静默四舍五入。
- 在提交首次发送标记和发起网络调用前拒绝不支持的币种、超过 V1 锁定精度、无法按渠道规则精确表示或越界的金额。Adapter 须拒绝超过三位有效小数的输入，禁止通过量化或四舍五入绕过限制。渠道表示必须精确逆换算为原始锁定金额。若某渠道需要的精度已在入库时丢失，Adapter 无法从三位小数的存值验证原金额。该渠道的超精度能力须等数据库模型迁移后再启用。仅能证明全局未曾发放发送权限时，才可记确定的本地未发送失败。可能已发送的记录继续使用原条款和原账户查证。
- 首次发送标记同时固定转换版本和规范化发送值，后续查询、结果核验及获批重发、补偿均追溯原值。响应所报币种或按原规则逆换算的金额不符时保留证据，交人工核查，禁止推进消费。退款接口的金额格式也须在启用前单独验证。

**入库前边界。** 基线创建 API 接收空对象和可选幂等键，金额由 `create_order()` 从 `PurchaseRequest.final_amount` 复制。仓库无创建订单的输入 serializer，`_order_data()` 只格式化响应。初次和修订报价共用 `_create_revision()`，以 `quote_values()` 按既有币种规则计算报价，再写入同样是 36 位总精度、3 位小数的 `final_amount`。订单复合外键和不可变触发器约束已存条款，PaymentAttempt 又从锁定订单复制。基线没有覆盖这些写入边界的独立 36/3 原值校验。 [创建入口](../orders/views.py#L48) · [订单写入](../orders/services.py#L76) · [响应金额](../orders/views.py#L144) · [报价计算](../purchases/quotes.py#L77) · [报价写入](../purchases/services.py#L81) · [报价模型](../purchases/models.py#L30) · [锁定条款](../orders/migrations/0001_initial.py#L9) · [尝试写入](../payments/services.py#L48)

Stage 2C.1 应在 `PurchaseRequest.final_amount` 的全部受支持写入路径和 `Order.amount` 写入服务中，在 ORM 或 SQL 绑定前校验准备存储的金额。初次及修订报价均在既有报价规则产出最终金额后校验。既有报价舍入负责定义业务报价，入库校验禁止再舍入以适配列精度。规范金额使用有限的 `Decimal` 或可精确解析的十进制输入，拒绝二进制浮点。用足够精度做精确等值检查，要求金额可无损表示为三位小数，且整数部分至多 33 位，总存储精度不超过 36 位。允许 `10.1200`，因为它与合法值精确相等。拒绝 `10.1201` 和整数部分溢出。覆盖实际持久化入口，新增导入或批量写入口也须先通过同一校验。历史金额若已在 PostgreSQL 定宽 `NUMERIC` 写入时被量化，后续 Adapter 无法从存值恢复原精度。 [PostgreSQL NUMERIC 精度与标度](https://www.postgresql.org/docs/17/datatype-numeric.html)

### 3.3 请求受理窗口

渠道受理上限为两条截止线中较早者。首次发送标记与该绝对时刻一起提交。渠道应在受理端拦截迟到请求，启用条件见第 9.2 节。截止前已受理的交易可能晚到成功，收款事实仍需持久化。是否允许在条款相同、仍有资格且渠道幂等保证足够强时同 Key 重发，留待审批。可能发送后默认只查询。渠道幂等窗口耗尽且无可靠结论时交人工处理，保持 UNKNOWN。未来 Webhook 验证真实性和交易条款后走同一证据及确认入口。

## 4. 持久成功意图与库存消费

### 4.1 独立收款证据与成功意图

**证据追加权。** Worker 在确认响应真实性、原账户、原 Key 和已提交的发送记录后，可独立追加不可变的收款观测。租约有效与否均走同一路径，按第 3.1 节去重。在独立 PostgreSQL 事务提交观测和可扫描待处理项，保存来源、已核验的原 Key、金额币种、渠道时间与本地验证时间，以及安全的证据引用。另保存 PostgreSQL 记录观测的时间。渠道收款时间用于审计，消费授权仍由第 4.2 节的锁内采样裁决。旧 Worker 只可追加观测，不能更改既有证据或处理结论、PaymentAttempt 状态和渠道单号、租约与调度字段、Order、Reservation、成功意图或库存。账本禁止保存凭据与原始请求。未能匹配原交易的矛盾观测留待人工，禁止把它当成可关联的成功。

**业务推进权。** 新的有效租约持有人取得业务行锁后重读未处理的观测，核验唯一归属的单笔足额收款及原账户、原 Key、金额和币种，原子写入 `PaymentAttempt.SUCCEEDED`、`succeeded_at`、渠道单号和 `PaymentSuccessIntent.PREPARED`，并标记证据已关联。业务回写再次校验当前状态、令牌和有效期。纯资金和证据写入在共享 Advisory Lock 下使用 `require_open=False`，在 Redis 不可用时仍与独占库存恢复互斥。消费授权与落地通过两道库存维护门。

观测和本地确认之间崩溃时，由扫描任务领取待处理项并取得有效所有权。若另一笔 SUCCEEDED 已占用名额、渠道单号或收款证据归属冲突、存在多笔 capture 需归集，或历史 FAILED 无法推进，本地确认事务回滚，已提交证据由后续事务登记为人工核查。登记前崩溃时扫描仍能拾回。证据入库与新尝试创建使用相同 Reservation 串行化边界，未结清的收款观测阻止新尝试。若新尝试早于迟到观测创建，保留两笔账本，后续首次发送资格检查拦下未获发送授权的竞争尝试，已有可能发送标记的交易进入人工查证。**独立落库、异常恢复和重试阻断均为启用首次扣款的前置条件。**

| 成功意图当前状态 | 允许的下一状态 | 提交条件 |
| --- | --- | --- |
| 新建 | PREPARED | 原账户、原 Key、金额及币种已核验，并唯一关联一份单笔足额收款证据，与 PaymentAttempt.SUCCEEDED 同事务确认，无消费授权。 |
| PREPARED | DISPATCHING、COMPENSATION_REQUIRED | DISPATCHING 首次填写完整授权和固定 UUID。确定不能交付且从未授权时进入 COMPENSATION_REQUIRED。重复处理可读取原 PREPARED。 |
| DISPATCHING | DISPATCHING、APPLIED | 维持 DISPATCHING 时可更新运维元数据，保留原授权。可信入口核验消费回执并固化原 UUID 对应的核验记录；APPLIED 引用该记录，与 Reservation CONSUMED、Order PAID 及 `paid_at` 同一事务提交。 |
| APPLIED | APPLIED | 重复任务核对终态。保留原授权，按第 4.4 节维护 Redis 投影。 |
| COMPENSATION_REQUIRED | COMPENSATION_REQUIRED | 保留收款事实与无授权结论，更新人工待办或独立退款账本引用。 |

```mermaid
stateDiagram-v2
    [*] --> PREPARED: 单笔收款唯一归属，同事务确认 Attempt SUCCEEDED
    PREPARED --> DISPATCHING: 截止前有效采样，原消费 UUID 授权已提交
    PREPARED --> COMPENSATION_REQUIRED: 从未授权，已确认无法交付
    DISPATCHING --> DISPATCHING: 使用原 UUID 执行或重放
    DISPATCHING --> APPLIED: 原 UUID 核验记录和三个业务终态同事务提交
    APPLIED --> APPLIED: 保留原核验引用，重建可另追加证据
    COMPENSATION_REQUIRED --> COMPENSATION_REQUIRED: 保留证据，登记人工处置
```

表外状态转换均拒绝，包括 PREPARED → APPLIED、DISPATCHING → COMPENSATION_REQUIRED、两种终态的互转和回退。PREPARED 可更新非状态元数据，显式状态写入须遵守转换矩阵。第 7.4 节定义 PostgreSQL 强制保护。

**V1 已授权异常的结案选择。** DISPATCHING 保持授权，允许原 UUID 继续收敛。即使人工发现当前无法交付，V1 仍冻结并升级该项，保留库存扣减和证据，禁止线下先退款、撤销授权、改用其他消费 UUID 或直接归还库存。告警包含授权年龄与责任人。未来如批准人工撤销，须先持久撤销授权，并在 Redis 建立阻止迟到命令和旧代请求的栅栏。验证在线执行与离线重建均拒绝原授权后，才可释放库存或登记退款。V1 补偿候选必须能证明从未授予消费权，按已核验原收款去重，人工确认退款终态。

### 4.2 消费授权与两条截止线

本阶段采用**持 Reservation 行锁，在两条截止时间前完成有效采样，且该授权最终提交**作为裁决规则。PostgreSQL COMMIT 可以跨过截止时间。首次 Redis `consume` 和重放均可在截止后使用原 UUID。两条截止线限制新的授权，已获胜的授权继续占用原扣减。

1. **授权事务**。持有 `inventory_operation()` 的 session 级共享锁，按顺序取行锁。确认原 Order 仍是活动且未付款的 PENDING_PAYMENT，资金证据已关联，Redis HELD 记录的身份、数量、截止时间及 ZSET 分数匹配。检查完库存证据和竞争意图后，在 Reservation 锁内采样 Redis TIME，再用 PostgreSQL `clock_timestamp()` 复核两条截止时间，写入 DISPATCHING、固定 UUID、两条截止线及两侧决策时间。两侧有效样本均须严格早于两条截止线。Redis 以向下取整的 UTC 毫秒比较，避免精度转换把截止延后。锁等待前的时间无效。PG 与 Redis 偏差超出批准阈值或任一时间源无法确认可信时禁止新授权。任一样本超过批准的最大年龄时，在同一锁边界重新采样并重新核验两条截止，无法取得可信新样本则保持 PREPARED。时间证据不足本身不触发补偿。任一可信样本等于截止即视为截止已到。第 9.1 节的 2C.2 前置门禁须批准取样顺序、偏差测量、最大年龄、Provider 容差和告警规则。
2. **确认后执行**。PG 明确已提交时才允许调用 Redis。`PaymentSuccessIntent.DISPATCHING` 与固定 `consume_operation_id` 从此刻起构成该 Reservation 的持久 PG 隔离；所有同 Reservation 的释放、过期及其他修改路径都必须持行锁检查并拒绝。COMMIT 回包丢失后换连接重读意图和授权字段。找不到已提交授权时禁止消费，若要重新评估则重新取锁及采样。在线连续操作保留原 session 共享锁，恢复重取。每次 `consume` 前复核持久授权及两道门，Lua 首先写入同 UUID 的 Reservation guard，再执行 CONSUMED、回执和 ZREM。按第 4.4 节经可信入口验证回执，原子提交核验记录、CONSUMED、PAID、`paid_at` 与引用该记录的 APPLIED。只有该 PG 事务已提交后，才允许清理 Redis guard；清理失败不影响账本正确性，后续扫描幂等补做。新授权时钟门禁不会作废已提交的有效授权，恢复仍用原 UUID。Provider I/O 始终在事务和库存锁之外。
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
| `consume` 首次 | 在单次 Lua 内按顺序校验全局维护门、命名空间、Reservation Hash 当前为 HELD、ZSET 原分数，以及原授权 UUID、预留身份、数量、两条截止、原 Redis/PG 决策样本及其锁定条款。所有可预见失败校验必须在首个写入前完成，包括相关键类型、现有回执状态和完整回执序列化。通过后，**首个 Redis 写入**是在现有 Reservation Hash 记录中写入 `consume_guard_operation_id=operation_id`，保持状态仍为 HELD；该字段不设 TTL。随后才将记录更新为 CONSUMED、写入完整 CONSUME 回执并删除对应 ZSET 成员。stock 和原请求哈希保持原值。正常在线回执标记 `REDIS_EXECUTION`，以 Redis TIME 记录 `executed_at_ms`。Lua 出错不会回滚已执行的写入，因此首个 guard 写入成功后，任何后续运行时错误或 Worker 终止都会留下可识别的 Reservation 级隔离标记。成功路径也不立即清除此标记，必须等 PostgreSQL 的 APPLIED 事务提交后再清理。 |
| `consume` 重试 | 若记录为 HELD、guard 与原 `operation_id` 一致、原 ZSET 分数和全部锁定证据仍匹配且不存在消费回执，可在同一 UUID 下继续首次消费；这表示 guard 已写入但消费数据尚未改变。若记录为 CONSUMED、guard 与原 UUID 一致、完整回执及锁定条款一致且 ZSET 中无该成员，则原样返回已有回执。guard 属于其他 UUID、状态组合不完整、回执缺失或矛盾、ZSET 与状态不符时返回 `CONSUME_QUARANTINED`，不得普通重试修补。单凭 ZSET 成员不存在不能认定消费。脚本只接受持有已提交账本授权的内部协调入口提交的操作。 |
| `inspect_hold`、`release`、`expire`、`due` | `inspect_hold` 可只读返回 guard 供诊断。`release`、`expire` 及未来任何修改同一 Reservation 的 Lua 分支，必须在首个写入前检查 `consume_guard_operation_id`；存在 guard 时返回 `CONSUME_QUARANTINED`，不改变 Hash、ZSET 或 stock。`due` 不派发带 guard 的 Reservation。PG 服务层还必须检查持久化的 DISPATCHING 意图，Redis 检查是第二道防线。回执通过 `operation_type` 区分 RELEASE、EXPIRE 和 CONSUME。 |
| `clear_consume_quarantine` | 新增仅供库存协调服务调用的幂等清理操作。调用前，协调服务必须从 PostgreSQL 重读并确认对应意图已提交为 APPLIED，且已引用匹配的 ReceiptVerification。Lua 再核对 Reservation 为 CONSUMED、`operation_id` 与 guard UUID 相同、完整 CONSUME 回执一致且 ZSET 中无该成员，才移除 guard。若清理失败或响应丢失，guard 保留或重复清理返回已清理；独立扫描器可在重新核验 APPLIED 后重试。不得在 PREPARED、DISPATCHING 或仅收到 Redis 成功响应时清除。 |

**双层 Reservation 隔离。** 在调用 Redis 前，PostgreSQL 已先提交 `PaymentSuccessIntent.DISPATCHING` 和唯一 `consume_operation_id`；该行是跨进程、跨重启的持久化 PG 隔离依据。所有可能释放、过期或修改同一 Reservation 的 PG 服务路径，必须先锁定 Reservation 行并检查该意图；处于 DISPATCHING 时拒绝操作。Redis 侧在现有 Reservation Hash 中保存 `consume_guard_operation_id`，由 `consume` 的首个写命令建立；所有相关 Lua 写分支检查它。所有库存写脚本只能经受信任的库存协调入口调用，该入口在 Redis I/O 前持有既定 PG 协调锁并检查 PG 意图。Redis guard 缺失而 PG 仍为 DISPATCHING 时也必须失败关闭，不能据此推断 Redis 未执行；先走核验或恢复。该隔离只阻断同一 Reservation，不暂停无关 Reservation 的正常库存操作。

**部分写入与进程终止。** 故障注入覆盖 guard 写入后、CONSUMED Hash 写入后、回执写入后及 ZREM 前的进程强制终止。只要 PG DISPATCHING 已提交，同一 Reservation 的服务层释放、过期和其他变更就持续被阻断；只要 Redis guard 已写入，Lua 侧同样拒绝相关写操作。Worker 不负责、也不需要在异常处理中同步关闭全局维护门。`InventoryControl.writes_paused` 与 Redis 全局 `maintenance` 仍用于命名空间级离线恢复：恢复协调器取得独占 Advisory Lock 后关闭两道门，再执行 `--check`、临时回放和发布。只有隔离范围无法确定、guard 与账本冲突或命名空间整体不可信时才升级为全局隔离。若全局恢复无法关闭其中一道门，保留已关闭的一道并禁止恢复写入。

部分写入或 guard/账本矛盾时，保留 DISPATCHING、原 UUID 和原库存扣减，不得确认 APPLIED 或 PAID。只有 HELD、guard 同 UUID、原 ZSET 分数和全部原始证据一致且没有回执的状态，才允许同 UUID 继续；其他部分状态交第 4.4 节核验或恢复。任何一步都禁止只凭 ZSET 成员缺失确认消费。故障注入限隔离验收，生产 Lua 无注入开关。

### 4.4 Redis 回执丢失与重建证据

`rebuild_inventory --check` 只读检查操作归属、决策证据、库存快照及竞争终态。命名空间级确认恢复沿用独占 Advisory Lock、PG `InventoryControl.writes_paused` 与 Redis 全局 `maintenance` 双维护门、临时回放、原子发布和快照核验。两道全局维护门用于离线命名空间恢复，不是单笔 consume 的崩溃保护；单笔保护由第 4.3 节的 PG DISPATCHING 与 Redis Reservation guard 提供。验证可用库存等于该票种基准容量减去仍占库存的 HELD 与已 CONSUMED 数量。合法释放、过期各计一次归还，先按现有规则处理待核对的原始请求。

**隔离标记核对。** 对 PG 为 DISPATCHING 的每笔消费，`consume_operation_id` 是权威隔离身份；当前 Redis 命名空间中的 `consume_guard_operation_id` 必须与之相同。若 Redis 仍为原始 HELD，且 guard、ZSET、请求及授权证据完全匹配，可按原 UUID 继续；若为完整 CONSUMED 回执，则核验后推进 APPLIED。guard 缺失、UUID 不同或状态组合矛盾时，禁止该 Reservation 的普通释放、过期和消费重试，标记 `--check` 失败并进入受控核验。若 `--check` 证明当前命名空间及原 HELD、ZSET、请求和库存证据完整，恢复协调器可在独占锁和双全局维护门下为该授权写回同一 UUID guard，再继续原操作；若命名空间完整性无法证明，则按全量恢复处理。不得把 guard 缺失当作从未执行。PG 已 APPLIED 但 Redis guard 尚存时，先验证 APPLIED 与其原核验记录，再执行第 4.3 节的幂等清理。

**核验责任。** 在线库存协调服务负责从受信任的当前 Redis 命名空间读取和核验原始回执，包括 CONSUMED Hash、ZSET、操作 UUID、预留身份、锁定条款、原决策、来源和 Redis 执行时间。库存恢复组件在独占锁及两道关闭的维护门下，从已提交授权或权威终态生成重建投影，核对本批实际发布结果。恢复遇到完整原始回执时可交在线核验器按原规则验证。PostgreSQL 只验证调用权限、持久证据归属、字段组合和业务状态一致性。外键和哈希都无从证明 Redis 实际执行或发布。

**消费回执核验账本。** `ReceiptVerification` 保存独立主键、`operation_id`、`reservation_id`、`receipt_source`、`receipt_payload_hash`、`verified_at`、`executed_at_ms`、`rebuilt_at_ms`、`recovery_batch_id`、`canonicalization_version` 和规范内容。核验入口生成或验证规范内容，并按指定的确定性编码计算 SHA-256。摘要覆盖来源、身份、锁定条款、原授权及该来源的时间与批次字段，不含 PostgreSQL 另行生成的 `verified_at`。同一版本同一内容必须同哈希。版本不可变，历史按写入时版本解释。将来若改变回执字段语义，先显式版本化回执结构，并维护旧解码器。禁止用新版本重算覆盖历史。重试按来源唯一键读取原记录，使用其原版本校验内容。未知版本或矛盾证据均失败关闭。

**核验写入权限。** 普通 Payment Worker 无核验表 INSERT、UPDATE、DELETE 权限。在线库存核验与库存恢复使用不同的受限数据库调用角色及各自的追加函数，函数内部固定来源、生成 `verified_at`，不接收调用者提供的这两项。入口只接收已由相应组件核验的内容，按版本生成或复核规范编码和摘要后再写入。禁止把已提交记录改写或删除。第 7.4 节列出函数和角色的具体约束。

**恢复批次证据。** 发布前持久化批次目标命名空间、候选快照摘要和逐操作记录。逐操作使用 `(recovery_batch_id, operation_id, reservation_id)` 唯一关联已授权的消费，并保存相应快照证据或哈希。发布后恢复组件重读目标投影，核验实际快照和每项操作的 CONSUME 证据，记录批次完成状态、快照核验结果、投影发布状态及确认时间。只有以上证据均成功并已提交，且对应操作确在该批次内，才能追加 POSTGRES_REBUILD 核验记录。批次完成指库存投影已经验证且发布，随后才写核验记录及未确认的业务终态。失败、进行中、未发布或快照与操作错配的批次均不能推进 APPLIED。发布后崩溃时保留两道门，恢复组件可在确认当前投影确为该批次且重验通过后补记完成。已标记失败的批次保留原证据，另立批次重试。

| `receipt_source` | 核验与时间契约 |
| --- | --- |
| `REDIS_EXECUTION` | 在线 Lua 原始回执，`executed_at_ms` 非空，`rebuilt_at_ms` 和 `recovery_batch_id` 为空。每个操作至多一条此来源的核验记录。恢复可以保留仍可独立核验的原始证据。 |
| `POSTGRES_REBUILD` | 恢复组件使用原 `operation_id` 和 `reservation_id`，`rebuilt_at_ms` 和 `recovery_batch_id` 非空。该行的 `executed_at_ms` 必须为空。已有原始执行时间仍通过独立的 `REDIS_EXECUTION` 记录展示。临时空间执行 Lua 产生的结果发布为重建来源。每操作每恢复批次至多一条记录。 |

首次确认 APPLIED 时，核验记录的追加或已提交匹配记录的复用，与意图引用该记录、Reservation CONSUMED、Order PAID 和 `paid_at` 在同一 PG 事务完成。APPLIED 的原确认引用一经提交保持不变。随后可追加真实的重建核验记录，证明投影恢复情况。

| 持久状态与 Redis 证据 | 处理及开放条件 |
| --- | --- |
| DISPATCHING，完整 CONSUME 回执仍在 | Redis guard 必须与原 `consume_operation_id` 一致。在线入口核验原回执；已有重建回执须由恢复入口核验原 UUID、Reservation、已完成且核验发布成功的批次、操作成员及目标快照证据。固化对应来源的核验记录，再共同提交业务终态。PG APPLIED 提交后才清理 Redis guard；清理失败由扫描器幂等补做。命令响应丢失也走此路径。stock 原值保留。 |
| DISPATCHING，Redis 仍是证据一致的 HELD | 若 guard 存在，必须与原 UUID 一致；原请求、预留身份、分数及票种库存一致、没有消费回执或竞争终态时，才可按同一 UUID 继续已提交授权。若 guard 缺失或不匹配，禁止普通重试；恢复协调器须先在独占锁和双全局维护门下证明当前命名空间完整，再写回同一 UUID guard。无法证明时按全量丢失恢复。 |
| 未确认消费遇到局部缺失，或任一状态有矛盾证据 | PG DISPATCHING 持续有效；任何已存在的 Redis guard 必须保留，普通服务层及 Lua 写操作均阻断该 Reservation。局部缺键、CONSUMED Hash 缺回执、回执已写但 ZSET 成员仍在、guard 与账本不符、回执与锁定条款不符及其他终态由 `--check` 报告。不得普通重试修补，不得因此触发全量回放；受控离线核验时才取得独占锁并关闭双维护门。 |
| 已确认命名空间全量丢失，PG 为 DISPATCHING | 在独占锁与双维护门下核验原请求账本、Order、Reservation、已提交授权及竞争意图。临时态先按 HELD 计原扣减并排除普通到期，并在目标 Reservation 记录中重建与 `consume_operation_id` 相同的 guard，再按原采样和 UUID 重放，库存增量为零。先持久化批次及预期快照摘要，再发布 POSTGRES_REBUILD 回执。核验已发布快照与逐操作证据，提交批次已完成且核验及发布成功，再用同一批次补 PG 核验记录和业务确认。PG APPLIED 提交后才可清理 guard。证据不完整或残存数据无法解释时保持维护门。 |
| PG 已 APPLIED，Redis 回执或投影缺失 | 核验同一交易的 APPLIED、CONSUMED、PAID、已持久化的原确认核验记录及一致的残存账本。构造原 UUID 的 POSTGRES_REBUILD 回执，验证库存及 ZSET 后按批次追加重建核验记录，保留原确认引用。若残存 Reservation 带有同 UUID guard，验证 APPLIED 和原核验记录后清理；若无 guard，不凭空补造。两道维护门在快照和 PostgreSQL 的核验与确认均完成后开放。按 CONSUMED 原账只扣一次，无需再次消费。若 V1 的 PG 核验记录缺失或证据矛盾，保持维护门并升级人工。 |

只有确认受影响数据范围及 PG 账本完整，才使用全量丢失分支。快照发布后 PG 确认失败时保持两道维护门。重新核验已发布的来源、原 UUID、命名空间和匹配的持久批次摘要后幂等补确认。批次或实际快照不符时保留维护状态，交人工核查。PG 提交响应丢失时先重读 APPLIED、其引用的核验记录和同一业务终态，再决定是否重试。老账本中无操作证据的 CONSUMED 保留既有容量规则。

## 5. 支付时序

### 5.1 正常支付

```mermaid
sequenceDiagram
    participant B as Outbox Dispatcher / Celery
    participant W as Payment Worker
    participant P as PostgreSQL
    participant R as Inventory Redis
    participant V as 库存协调服务
    participant C as Provider
    B->>W: 投递 execute_payment_attempt(UUID)
    W->>P: 锁定 Reservation 和 Order，领取执行令牌
    W->>R: 读取 HELD、ZSET 和 Redis TIME
    W->>P: 经受控首发入口核验闸门和精确换算，UPDATE 原子写入首发字段组
    Note over W,P: 释放事务、行锁和库存共享锁
    W->>C: create_payment(原账户、原 UUID、锁定条款、受理截止)
    C-->>W: 返回收款结果
    Note over W,C: Adapter 核验原账户、原 Key、锁定金额和币种
    W->>P: 独立提交收款证据与待处理项
    W->>P: 核验单笔足额收款唯一归属，同事务提交 SUCCEEDED 和 PREPARED
    W->>P: 取得库存共享 session 锁与相关行锁
    W->>R: 复核 HELD、ZSET 和 Redis TIME
    W->>P: 持锁在截止前采样，提交 DISPATCHING 与固定消费 UUID
    Note over W,P: 即使 COMMIT 跨过截止，最终提交的授权仍可用原 UUID 执行；DISPATCHING 同时成为 PG 持久隔离标记
    W->>P: 重新锁行并核对已提交授权
    W->>V: 在同一库存协调边界内提交已持久化的原 UUID 和授权证据
    V->>R: consume 首先写入 Reservation guard(operation UUID)
    V->>R: 写 CONSUMED、完整回执并移除 ZSET，stock 原值；guard 保留
    R-->>V: 返回原 UUID 的 CONSUME 回执
    V->>V: 核对 Redis 事实及原授权，生成核验内容与哈希
    V->>P: 以在线核验身份追加 REDIS_EXECUTION，同事务提交 CONSUMED、PAID、paid_at 和 APPLIED
    Note over V,R: 仅在 PG APPLIED 已提交后，才清理 Redis guard；失败由扫描器补做
    V->>R: clear_consume_quarantine(原 UUID)
    V-->>W: PG 已提交确认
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
    participant V as 在线库存协调
    participant X as 库存恢复
    W->>P: 经受控首发 UPDATE 提交可能发送标记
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
        alt 收款证据已归属另一订单、条款冲突、收款 ID 无效或存在多笔 capture
            Q->>P: 追加冲突观测并登记人工核查
            Note over Q,P: 保留原归属，第二订单禁止成功确认和消费
        else 单笔足额且归属核验通过
            Q->>P: 原子确认 SUCCEEDED 和 PREPARED，或接续原意图
            alt 唯一约束竞争失败或历史终态冲突
                Q->>P: 回滚业务确认，另事务保留观测并登记人工核查
            else 确认事务已成功提交
                alt 本地截止后首次核实成功且无授权，或过期/释放先胜出
                    Note over P,C: 渠道可在截止前已收款，渠道时间不会补发授权
                    Q->>P: 保留 SUCCEEDED，意图进入 COMPENSATION_REQUIRED
                    Note over Q,R: 禁止消费或置 PAID，交人工退款或补偿
                else 仍有机会交付，或已有授权
                    alt 两侧截止前采样且授权已提交
                        Q->>V: 接续已提交的原消费授权
                        V->>R: consume(同一授权，首次执行可以晚于截止)
                        R-->>V: CONSUMED 回执
                        V--xP: 核验记录及终态未提交
                        Note over P,R: PG 仍为 DISPATCHING，Redis 可已有回执
                        alt 在线核验原始回执通过
                            V->>R: 核对原始回执与原授权
                            V->>P: 以在线身份追加原始核验记录，同事务提交业务终态
                        else 需要恢复核验
                            alt 已满足重建条件
                                X->>P: 登记恢复批次摘要和操作 UUID、Reservation
                                X->>R: 发布或重读同批次快照并逐操作核验
                                X->>P: 先提交批次完成、快照核验及发布成功证据
                                X->>P: 以恢复身份追加重建核验记录，同事务提交业务终态
                            else 部分写入或无法核验批次
                                X->>P: 保留 DISPATCHING，禁止 APPLIED 和 PAID
                                Note over R,X: 保持两道维护门关闭，仅进入核验或确认恢复
                            end
                        end
                    else 授权条件暂无法确认
                        Q->>P: 保留 PREPARED 并调度复查
                    end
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
| **A. Provider 成功，consume 失败** | SUCCEEDED + PREPARED 表示尚无消费授权。SUCCEEDED + DISPATCHING 表示授权已提交，且 PG 隔离持续有效。Order 尚未 PAID。 | HELD/CONSUMED 部分状态可能存在；Reservation Hash 中的 guard 与 PG 意图共同标识隔离。 | 已确认收款。 | PREPARED 重核资格，超过截止且无授权时禁止发起消费。DISPATCHING 先核验原 UUID、guard 和回执。guard 同 UUID 且状态仍为证据一致的 HELD 时可继续原操作；其他部分状态禁止普通重试。Worker 被强制终止也不影响 PG guard；已有 Redis guard 时 Lua 侧同步阻断。仅同一 Reservation 被隔离，无需 Worker 关闭全局维护门；范围不明或账本矛盾时才由恢复协调器启用双全局门。无 APPLIED、PAID 或 stock 变化。 | guard/账本冲突、局部状态无法核验或恢复超过 SLA。 | PREPARED 且确定无法交付时进入补偿。DISPATCHING 在 V1 保持扣减与原授权，冻结并升级，禁止先退款。 |
| **B. Redis consume 成功，PG 提交失败** | SUCCEEDED + DISPATCHING。确认事务未提交时 Reservation 仍 HELD（若只完成部分 Redis 写入则以 guard 隔离），Order 未 PAID，事务内核验记录也未落库。提交响应丢失时先重读 APPLIED、其核验记录及业务终态。 | CONSUMED，带固定 UUID 回执和仍保留的 guard，ZSET 无该成员，stock 原值。 | 已确认收款。 | guard 阻断同 Reservation 的释放、过期及其他 Lua 写操作。按第 4.4 节核验原回执；确认全量丢失后，恢复按原授权重建 guard 并重放，部分状态则保持该 Reservation 隔离。命名空间级恢复才使用双全局门。恢复须先提交已完成、快照核验且发布成功的批次及逐操作证据，再由对应受限身份写核验记录。错配、未完成或未发布批次及越权写入不能确认 APPLIED。首次核验记录与业务终态原子提交。PG APPLIED 提交后清理 guard；清理失败由扫描器幂等补做。对已 APPLIED 的投影重建另追加核验记录，并保留原确认引用。 | 仅在账本或回执冲突时介入。 | 合法消费恢复完成后关闭交付待办。 |
| **C. 本地首次可信确认在截止后** | 无已提交授权时，保留收款证据及 SUCCEEDED，成功意图进入 COMPENSATION_REQUIRED，Order 禁止转 PAID。仅实际过期才由原过期流程结清 Reservation。截止前采样且最终提交的授权仍有效。 | 若仅 Order 到期，HELD 继续走原预留时限。预留过期获胜时按原 EXPIRE 回执归还一次。已有有效授权时保留原扣减。 | Provider 可在截止前已经收款。渠道收款时间不授予消费权。Provider 仍未决时继续查证。 | 无授权时只用原 Key 查询或确认资金，禁止消费及发起新扣款。有授权时只执行或重放原 UUID。若时钟失信且没有可信的截止事实，则保持 PREPARED，暂停新授权并复核。确证终局未扣款且实际预留已过期，符合条件时才结清 RECONCILING。 | 截止后确认收款且无授权、长期未知或证据矛盾。 | 无授权的可信收款交人工退款或补偿。已有授权的异常沿用冻结规则。 |
| **D. Provider 成功，但 Reservation 已释放** | 独立提交原交易的收款证据，再确认本地支付状态。若实际收款证据已归属另一订单、历史唯一约束或终态阻止确认，保留原证据和冲突观测，转人工核查。阻止第二订单自动成功、消费和新扣款。保留原订单、替代订单和原 ReleaseIntent。 | RELEASED，复核原回执及库存。 | 已确认收款，可能来自历史冲突。 | 只查询和核对原交易归属及交付证据。释放终态禁止消费。 | 需要核实原交易、替代订单及实际交付。 | 经核查无法交付时进入补偿，使用独立退款账本。 |
| **E. Worker 崩溃** | 无发送标记时只有执行租约。有标记而无结果时为可能已发送。资金结果和消费授权已提交时，各自由账本继续推进。 | 取决于崩溃点，从 HELD 到可核验的 CONSUMED。 | INSERT 不授予发送权限。受控 UPDATE 未提交时可重新核验资格，有持久标记或历史证据不足时查证原账户。 | Beat 接管过期租约。可信的未发送尝试重新验证资格后可首次发送。有标记则走 UNKNOWN/查询，扫描拾回已提交的收款观测。有消费授权则续办原 UUID。核验与终态确认按第 4.4 节查验提交结果，使用原核验记录或幂等补确认。 | 渠道无法查询或库存证据互相矛盾。 | 无消费授权且确定无法交付时可进入补偿。已有授权适用 V1 冻结规则。 |
| **F. Provider 请求超时** | UNKNOWN，保留发送标记和原尝试名额。租约期限、回退计数与结果独立。账户、原 UUID、受理截止和发送条款固定。 | 库存按原时限运行，允许合法到期。 | 可能已扣款，迟到但经核验的响应仍保留。 | 使用原账户与 UUID 对账，接管者处理已入库观测。无效收款 ID 转人工核查，禁止修剪或折叠成另一笔可确认交易。重试用有界退避。普通未找到也保持 UNKNOWN。 | 超过核查 SLA 或渠道可查询窗口。 | 只有收款和无法交付均确认后才进入补偿。 |
| **G. Provider 查询接口暂不可用** | 保留 PENDING/UNKNOWN，写安全错误码、查询次数和下次时间。证据不足时可转 UNKNOWN。 | 沿用库存生命周期和已有授权。 | 本次无法核实。 | 重试查询，指数退避并加抖动。超出 SLA 告警，持久记录仍可恢复。 | 延迟超过 SLA、凭证配置持续错误或结果相互矛盾。 | 等待资金及交付事实。 |
| **H. 两个 Worker 同时处理** | 领取受 PG 行锁及有效令牌保护。并发首发授权只允许一次受控 UPDATE，另一连接不能覆盖或清空字段。成功意图与尝试一对一，规范收款证据只可关联一个意图。 | 单一消费授权，重复同 UUID 返回原回执。 | 渠道按原 Key 防止重叠网络调用产生第二次扣款。 | 重投退出或接续持久状态。旧 Worker 只可追加已验证的不可变观测，受栅栏保护的业务写入被拒绝。当前持有人处理观测，必要时查询原渠道账户。跨订单争用同一收款证据时，由 UNIQUE 保留一个归属，失败方转人工核查，禁止确认第二订单。 | 渠道违反幂等合同或返回冲突结果。 | 正常重复消息只触发协调，无额外退款动作。 |

仅 Order 付款窗口结束时停止新发送授权和新的消费决策，Reservation 保持原库存时限。截止前有效采样且最终提交的消费授权仍可使用同 UUID 执行。RECONCILING 结清为 EXPIRED 还需要确认实际 Reservation 已过期、没有消费授权，且该 Reservation 上已无其他非失败支付。任何新号重试继续由现有支付创建资格控制。A–H 任一路径遇收款归属或条款冲突，均独立保留观测并转人工核查。V1 遇部分或多笔 capture 时拒绝自动确认，禁止以同一实际收款放行第二个订单。

## 7. Worker 调度与变更清单

### 7.1 执行队列和恢复扫描

- **运行身份。** DDL 使用 Migration Role。专用 Django/Celery Worker 用独立 Runtime LOGIN，运行时核对 `session_user` 和 `current_user`、角色标志、成员关系和保护表所有权。数据库管理员使用 `configure_payment_worker <runtime> <function_owner>` 授予 Worker 必需的列级更新和受控函数 EXECUTE。Runtime 无表所有权、公共 schema CREATE、迁移身份成员资格、首发字段、账户绑定或 Attempt 业务结果写权限，也无收款观测表写权限。函数所有者为专用 NOLOGIN，受限授权及观测入口使用固定搜索路径和限定表引用，撤销 PUBLIC EXECUTE。普通 Worker 无法直接开闸。
- **重新投递。** 已有扫描任务继续使用 `FOR UPDATE OF outbox SKIP LOCKED` 领取过期 PUBLISHING，然后按到期时间选择 PENDING 和可恢复的 Emulator PUBLISHED。发布成功把 `next_attempt_at` 推至投递宽限之后。已持久化 UNKNOWN 的任务还须到达 `next_reconcile_at`。当执行或对账租约失效且继续符合资格，扫描器重发同一 Outbox 行和原尝试 UUID。PUBLISHED 仅表示 Broker 曾接受消息。投递失败、发布方退出和 Broker 丢失均不会移除 PostgreSQL 待办。
- **执行与查证。** 无发放标记的可执行任务领取执行租约，仍需经过闸门、锁定条款和预留资格检查。已有标记的过期执行或到期 UNKNOWN 领取互斥的对账租约，使用原账户和 UUID 调用 query。使用数据库时间、新 Token、短事务和所有权 CAS。超时、不可用、普通 NOT_FOUND 维持 UNKNOWN，按对账次数持久化指数退避和抖动；Emulator 的普通查询无终局未扣款证明，故不据此转 FAILED。
- **成功交接。** 经 Emulator 验证的单笔观测按原账户及收款 ID 去重，受控入口保存 Attempt UUID、锁定金额币种、收款 ID 与验证时间。迟到 Worker 可追加匹配的不可变观测，只有有效 Token 可推进 Attempt 为 PENDING。这个 PENDING 表示模拟收款证据待 M2 处理，退出本阶段执行重投。正式规范收款证据、成功意图、PAID、库存消费与补偿仍按第 4 节后续实施。
- Beat 按现有 15 秒周期发出扫描信号，Emulator 扫描与执行任务由专用 `payment_execution` Worker 处理。Worker 重启以 PostgreSQL 待办恢复。缺原始 Outbox 或发送历史不明的历史记录仍需人工核查。 [Celery 任务确认与 Worker 丢失](https://docs.celeryq.dev/en/v5.6.3/userguide/tasks.html) · [Celery Redis 可见性超时](https://docs.celeryq.dev/en/v5.6.3/getting-started/backends-and-brokers/redis.html)

**R2 复审补项。** PostgreSQL 受控函数负责生成及接管执行和对账 Token。Worker 无 PaymentAttempt 直接写权限，启动核验会拒绝仍持有旧列授权的角色，升级时须重跑权限配置。未获首发授权的尝试只在持锁核实任一截止线已到、有效 Token 仍归当前 Worker、首发标记及渠道单号均为空时才以 LOCAL_NOT_SENT_DEADLINE 终结。Inventory 过期流程仍拥有库存状态。若 Reservation 已 EXPIRED 且其全部支付尝试已失败，可关闭原 RECONCILING 订单。有首发标记的尝试继续查询。对账持有人先核对已落库的迟到观测，匹配原尝试、原账户和锁定条款时直接接续本地交接，剩余场景才查询 Emulator。

**R2.1 启动权限与 Emulator 终局结果。** 专用 Celery Worker 在连接 Broker 前核验实际 PostgreSQL 登录和当前身份。权限配置命令与 Worker 共用核验逻辑。Runtime 不能拥有受保护的账户、账本、闸门、Outbox、库存和订单表或受控函数，不能拥有数据库或 public schema 的创建权限。核验 PostgreSQL 有效授权，包括通过 PUBLIC 获得的权限、表级写权限及列级 INSERT、UPDATE 和 REFERENCES。Outbox 仅允许既定投递元数据列的 UPDATE，且不得转授权。Runtime 和函数所有者在现有应用 schema 以及数据库级都不得拥有 CREATE 权限。本机允许 PostgreSQL 的会话级 TEMP，受控 SQL 使用限定名访问业务对象，pg_temp 在固定搜索路径末尾。七个受控函数共用专用 NOLOGIN 所有者，EXECUTE 由签名白名单控制。Emulator 禁用时，专用队列的初始订阅及动态订阅均被拒绝。任务入口会再次核验权限。

Emulator 在原账户、原 UUID 下，确认截止已到且没有收款记录时，原子持久化带原发送条款和判定时间的 410 终局未受理记录。普通查询对未记录的 Key 仍返回 404。有持久记录时可用原账户、UUID 查回 410，即使首次回复丢失、默认账户切换或 Emulator 时钟回拨也不会重新受理。Adapter 核对原账户、UUID、金额、币种、转换版本、截止及判定时间。匹配且当前租约有效、没有收款单号或收款观测时，受控数据库入口才允许 FAILED，并记录 EMULATOR_NOT_ACCEPTED_DEADLINE，同时清除该尝试的后续对账调度。409、普通 404、证据不符或 I/O 不确定均保留 UNKNOWN 与退避。该终局入口只推进支付尝试，保持订单和库存状态。本机合同信任受控的 loopback Emulator 进程及其账本，内容匹配仅验证该合同。真实渠道的身份认证、终局合同和时钟容差须单独验证。

### 7.2 首次发送关闭与在途排空

1. **关闭权限发放。** 所有 Worker 在提交首次发送标记前，按业务锁顺序取 PostgreSQL 控制行共享锁并检查闸门。关闭操作只锁控制行，提交后任何新事务都无法发放权限。关闭时刻与已提交发送标记及受理窗口可供查询。Beat/Worker 的环境开关用于启停调度，已部署版本均须遵守这道持久闸门。
2. **识别迟到请求。** 已持有权限的旧 Worker 可能在最后一次本地检查后暂停，并于关闸后醒来。渠道仍可在原账户与原截止窗口内受理。若渠道提供可信的请求撤销，记录确认结果。否则保留已发放权限对应的未决尝试，保持查询和库存确认流转。旧租约的本地回写继续按令牌拒绝。
3. **区分发放关闭、受理排空和资金结清。** 闸门关闭提交后即可报告权限发放已关闭。只有所有已发放窗口在渠道侧确认关闭或撤销，计入已验证的时钟容差后，才可宣布受理排空。资金待办还要独立核实终局结果，期间保持原账户可访问并继续对账。回退前同时核对仍可发生的库存消费、退款待办及新旧版本的回执兼容性。

### 7.3 数据模型与迁移提案

| 前置顺序 | 变更 | 关键约束和兼容处理 |
| --- | --- | --- |
| **M1 执行证据与首发闸门** | 新建渠道账户身份表和独立 PG 首发控制行。PaymentAttempt 新增 nullable UUID `dispatch_lease_token`、`reconciliation_lease_token`，账户外键 `provider_account_ref`，首次发送标记、渠道受理截止、发送金额表示、发送币种与精确转换版本。 | 租约字段配对且两种租约互斥。账户身份不可变，尝试可预绑定账户，INSERT 首发字段组必为空。受控 UPDATE 原子写一次，撤销其他路径对首发字段的更新权。覆盖第 3.2 节入库前金额验证。按第 3.1 节审计历史数据、替换渠道单号唯一索引，保留旧状态机和渠道单号不可变保护。 |
| **M2 收款证据与消费账本** | 新建规范收款证据、不可变收款观测、独立证据处理记录、带规范化版本的 ReceiptVerification、双写入身份及恢复批次和逐操作证据。新建 PaymentSuccessIntent，独立 UUID 主键，PaymentAttempt 一对一且 PROTECT，保存 Order、Reservation、唯一收款证据、状态、授权字段及 APPLIED 对核验记录的引用。可空 `consume_operation_id` 在授权时首次赋值，作为 Lua 操作 UUID。 | 按第 7.4 节部署数据库保护。为操作核验记录、成功意图和相关 Attempt、Order、Reservation 加入提交时双向校验，并为 RELEASE/EXPIRE 加入同一 Reservation 锁下的授权归属检查。未结清的收款观测须在创建新尝试及首次发送授权时阻断冲突业务。 |
| **M3 补偿处置与运维追踪** | COMPENSATION_REQUIRED 与收款异常队列承载人工核查、处理人、退款终态或后续账本引用。独立退款账本及撤销消费授权由后续批准。 | 按原账户和实际收款去重。V1 已有授权的异常冻结并升级，未曾授权且确认无法交付的收款可进入人工补偿。保留原业务和库存证据。 |

先引入可空字段并盘点现有数据，再启用约束与消费者。迁移前审计历史 PAID、CONSUMED 与渠道单号绑定。存量未纳入该消费协议的终态保留原账本，禁止凭空生成授权、收款证据或原始回执。新的 V1 支付写入与恢复统一受下列约束保护。已有 PaymentDispatchOutbox 模型和消息契约沿用。M2 故障路径与恢复能力通过验收前，真实扣款保持关闭。线上出现 CONSUME 证据后，回退须完成第 7.2 节的排空核对，并确认旧版本能识别其余证据或已安全隔离。

### 7.4 PostgreSQL 约束清单

| 数据库机制 | 强制规则 |
| --- | --- |
| 账户键与支付单号部分唯一索引 | 账户自然键 `UNIQUE (provider, environment, merchant_account_key)`。PaymentAttempt 的复合账户外键校验 provider 一致。`CHECK (provider_payment_id IS NULL OR provider_account_ref IS NOT NULL)` 配合 `UNIQUE (provider_account_ref, provider_payment_id) WHERE provider_payment_id IS NOT NULL` 补齐作用域。 |
| 首发组完整性 CHECK | `CHECK (provider_dispatch_started_at IS NULL OR provider_account_ref IS NOT NULL)`。组 CHECK 要求标记为空时受理截止、发送金额、发送币种和转换版本均为空，标记非空时四列均非空，发送币种以锁定币种的规范代码存储并须等于 `currency`，渠道表示按固定转换版本生成。显式检查空值，避免 SQL UNKNOWN 放行半填行。CHECK 校验单行的字段组合。 |
| PaymentAttempt INSERT / UPDATE 触发器 | 保留现有 `payments_guard_attempt_write()` 保护并扩展。INSERT 允许账户预绑定，强制全部首发列为空，即使提供完整组也拒绝。UPDATE 用 `IS DISTINCT FROM` 拒绝清空或替换已绑定账户，首发写入后拒绝逐列改写标记及全部条款。首次授权只能经执行 Dispatcher 的受控 UPDATE，同一事务复核闸门、有效租约及原资格，再一次写齐。 |
| 首发授权数据库权限 | 运行角色不拥有表或受控函数。取消能绕过列保护的表级 UPDATE 授权，仅授予各角色所需普通列权限。仅受控授权函数可更新首发字段组，仅授权 Dispatcher 身份可执行，遵循下方函数和角色约束。现有 Broker 发布路径无发放权限。 |
| 入库前金额精度 | 36/3 字段和已存锁定条款约束沿用。定宽 NUMERIC 可能先量化，因此行 CHECK 或事后验证不能兜底原始精度。第 3.2 节的 Decimal 校验必须在报价和订单的受支持写入路径中先执行。 |
| 消费授权的 Reservation 隔离 | 在调用 Redis 前先提交 `PaymentSuccessIntent.DISPATCHING` 和固定 `consume_operation_id`，作为跨进程、跨重启的 PG 持久隔离标记。任何普通服务路径（含取消、过期派发器和批量扫描）若可能释放、过期或修改该 Reservation，必须先锁定 Reservation 行并检查关联意图；DISPATCHING 时拒绝普通 Redis 写操作。唯一例外是受控恢复协调器：它必须取得独占 Advisory Lock、关闭双全局维护门、验证原授权与命名空间证据后，只能按原 UUID 核验或恢复，不得发放新消费授权。该检查必须发生在普通 Redis I/O 前，不能只依赖提交时延迟约束，因为 PostgreSQL 无法回滚已发生的 Redis 写入。该 guard 仅隔离对应 Reservation，不暂停无关 Reservation 的正常操作。 |
| 收款证据唯一归属与观测保护 | 收款标识列均 `NOT NULL`。CHECK 拒绝空字符串、首尾空白和任意位置控制字符，固定 Unicode 空白及控制字符判定规则，使其与 Adapter 通用校验一致。渠道专属格式由相应 Adapter 验证。`UNIQUE (provider_account_ref, provider_collection_id)` 和 `PaymentSuccessIntent.collection_evidence_id NOT NULL UNIQUE` 外键保证单笔证据归属。可信观测与规范证据禁止 UPDATE/DELETE，另存处理状态。保留原始、规范 ID 及规则版本的审计关联和冲突观测。 |
| ReceiptVerification 约束 | 独立主键，`operation_id`、`reservation_id`、`receipt_source`、`receipt_payload_hash`、PG 生成的 `verified_at`、`canonicalization_version` 和规范内容非空。SHA-256 摘要长度为 32 字节。保留 `(operation_id, reservation_id)` 对授权的复合外键、`executed_at_ms`、`rebuilt_at_ms`、`recovery_batch_id` 来源及时间 CHECK。原始来源每操作一条、重建每操作每批次一条，以部分 UNIQUE 保证。拒绝 UPDATE/DELETE，关联外键禁止级联删除。 |
| 受限核验函数与角色 | 核验表对普通 Payment Worker 无直接 INSERT、UPDATE、DELETE 授权。在线核验角色和恢复角色分别只能执行自己的追加函数，互不继承，函数内固定来源和 PG `verified_at`，按版本生成或校验可信输入的规范内容及哈希。函数所有者为专用无登录、非超级用户角色，权限限定到相应写路径。 |
| 恢复批次及逐操作证据 | 非空 `(recovery_batch_id, operation_id, reservation_id)` 为操作记录的复合键，并以 `(operation_id, reservation_id)` 外键绑定原授权。重建核验行对该复合键设外键，同时保留批次关联。批次保存完成、快照核验、发布状态和确认时间、命名空间及快照摘要。操作记录保存属于该快照的逐操作证据或摘要。仅恢复受限入口可登记并推进批次，触发器拒绝篡改最终证据或删除记录。 |
| 成功意图复合外键 | 输入引用 `(payment_attempt_id, order_id, reservation_id)` 必须匹配 PaymentAttempt 的 `(id, order_id, reservation_id)`，以对应的非部分 UNIQUE 支撑。沿用 Attempt 对 Order、Reservation 的既有复合约束。确认事务核验意图对应规范证据的原账户、原 Key、金额和币种与 PaymentAttempt 一致，提交时触发器复核持久化条款。 |
| 成功意图 CHECK | 状态只允许矩阵中的四种。PREPARED、COMPENSATION_REQUIRED 的授权字段必须全空。DISPATCHING、APPLIED 的授权字段必须齐全，包括 `consume_operation_id`、预留条款、两条截止线、两侧决策采样及授权事务标识。金额、数量和时间使用明确的非空条件，且两侧有效样本均严格早于两条截止。APPLIED 必须填写 `applied_receipt_verification_id` 并以外键引用核验账本主键，其余状态该字段为空。CHECK 只验证本行。 |
| 唯一消费授权 | `UNIQUE (payment_attempt_id)` 保证一笔尝试仅一个意图。`UNIQUE (consume_operation_id) WHERE consume_operation_id IS NOT NULL` 保证操作 UUID 唯一。`UNIQUE (reservation_id) WHERE status IN ('DISPATCHING', 'APPLIED')` 防止同一 Reservation 存在两个有效授权，已 APPLIED 继续占用名额。 |
| 成功意图 BEFORE 触发器 | INSERT 只接收 PREPARED。UPDATE 强制第 4.1 节矩阵，身份和证据关联写入后不可变。仅 PREPARED → DISPATCHING 可写入完整授权，由触发器以 `pg_current_xact_id()` 记录授权事务 ID，后续所有授权字段保持原值。DISPATCHING 在 APPLIED 提交前持续作为 PG Reservation 隔离标记，不得清空、回退或改绑。APPLIED 触发器拒绝与授权事务 ID 相同的当前事务。进入 APPLIED 时首次填写的原确认核验记录引用之后禁止交换或清空。独立的 `BEFORE UPDATE OF status` 可强制显式状态写入矩阵，普通元数据更新可省略 status。DELETE 拒绝删除受保护账本行，避免撤销授权或释放唯一名额。 |
| 跨账本延迟约束触发器 | 在 PaymentSuccessIntent、PaymentAttempt、Order、Reservation 和消费回执核验账本建立 `AFTER ROW`、`DEFERRABLE INITIALLY DEFERRED` 约束触发器，提交时重读最终状态。意图的唯一规范收款证据须匹配原 Attempt UUID、账户、金额和币种，且 Attempt 为 SUCCEEDED。纳入 V1 的 Attempt 首次确认 SUCCEEDED 时，须同事务建立匹配的 PREPARED 意图。核验行须匹配意图的原消费 UUID、Reservation 及持久化授权条款和来源规则。重建行还须关联同一操作与 Reservation 的批次成员，并核对已成功完成、快照核验通过、已发布及发布时间已记录的批次。匹配目标命名空间及逐操作快照证据。APPLIED 必须引用符合来源规则且匹配同一 UUID 和 Reservation 的核验行，并同时有 Reservation CONSUMED 和 Order PAID、`paid_at IS NOT NULL`。纳入 V1 的 Order 新置 PAID 或 Reservation 因支付新置 CONSUMED 时，反向要求同一 APPLIED 与其核验记录。DISPATCHING 保持原 HELD 和未付款 PENDING_PAYMENT，禁止过期或释放提交；所有相应服务路径仍须在 Redis I/O 前检查 PG guard。持原 Reservation 行锁串行化授权、确认与冲突检查。触发器只验证持久化记录和业务状态，Redis 回执真实性由可信核验入口负责。 |

线上协议先提交 DISPATCHING，再执行并由可信入口核验回执，随后在一个 PostgreSQL 事务固化核验记录及三项业务终态。延迟约束允许按锁顺序写入，提交时拒绝缺失或错配核验记录、终态拆分及后续破坏组合。SQL CHECK 无法验证跨行数据或 Redis 执行，部分索引只负责唯一性。Redis 回执通过库存协调与恢复核验。应用数据库角色无权禁用触发器、TRUNCATE 这些账本或改 DDL。 [PostgreSQL CHECK、UNIQUE 和外键](https://www.postgresql.org/docs/17/ddl-constraints.html) · [PostgreSQL 约束触发器](https://www.postgresql.org/docs/17/sql-createtrigger.html) · [PostgreSQL 部分索引](https://www.postgresql.org/docs/17/indexes-partial.html) · [PostgreSQL 事务 ID](https://www.postgresql.org/docs/17/functions-info.html#FUNCTIONS-PG-SNAPSHOT)

受限写函数若采用 `SECURITY DEFINER`，使用明确的可信 `search_path`，只包含 `pg_catalog` 和禁止运行角色创建对象的可信 schema，`pg_temp` 置末。全限定访问可信对象，禁止拼接动态 SQL。建函数及撤销 PUBLIC 的 EXECUTE 同事务完成，只向对应调用角色授予精确函数签名的 EXECUTE。运行角色不拥有对象、不能继承或切换为函数所有者，亦不能经其他函数、视图、触发器或可写 schema 取得等效权限。角色和函数由迁移身份创建，部署前验证这些边界。 [PostgreSQL SECURITY DEFINER 安全要求](https://www.postgresql.org/docs/17/sql-createfunction.html#SQL-CREATEFUNCTION-SECURITY)

### 7.5 Redis 变更清单

在现有 Reservation Hash JSON 记录中新增可空 `consume_guard_operation_id` 字段，不新增全局停写键。`consume` 首先将该字段写为原 `operation_id`，保持 HELD 状态，再写 CONSUMED 与完整回执并移除 ZSET 成员；成功返回后 guard 继续保留，stock 不变。所有 Lua 写分支（至少 `release`、`expire`、`consume` 及未来同 Reservation 修改操作）在首个写入前检查 guard；存在 guard 且非同 UUID 的合法续办时返回 `CONSUME_QUARANTINED`，不得改变 Hash、ZSET 或 stock。`due` 不派发带 guard 的 Reservation，`inspect_hold` 可只读暴露 guard。

新增内部 `clear_consume_quarantine` 操作，只能由库存协调服务在确认 PostgreSQL APPLIED 与原 ReceiptVerification 已提交后调用；Lua 再验证 CONSUMED、原操作 UUID、完整回执及 ZSET 缺席后清除 guard。清理失败时 guard 保留，后续扫描器重读 PG APPLIED 后幂等重试。PG 为 DISPATCHING 但 Redis guard 缺失时，服务层仍失败关闭并交恢复流程，绝不把缺失标记解释为未执行。恢复重建时为每笔 DISPATCHING 授权重建同 UUID guard。

所有变更脚本沿用全局 `maintenance` 检查和 namespace 校验。`InventoryControl.writes_paused` 与 Redis 全局 `maintenance` 仅用于独占锁下的命名空间级恢复；普通单笔消费失败不关闭全局门，因此不影响无关 Reservation。复用 `inspect_hold` 的 TIME/索引证据。重建和审计扩展对 `operation_type=CONSUME` 的识别，按第 4.4 节记录和验证回执来源。保留 `reserve`、`release`、`expire` 对 stock、ZSET 和原请求结果的现有契约。

## 8. 分阶段实现与验收

| 阶段 | 实施范围 | 验收标准 |
| --- | --- | --- |
| **2C.1 执行基础及 Adapter 合同** | M1、注册任务、短事务领取失效租约、原账户绑定、首次发送标记、渠道截止与 Provider Emulator Adapter。 | 用独立 PG 连接与真实 Redis Broker 验证双 Worker、旧令牌业务写入被拒、Provider I/O 在事务外、同账户同 UUID 去重。注入发送标记前后中断及超时。覆盖 ORM INSERT、原生 SQL INSERT 拒绝完整或半填首发组，接受预绑定账户且首发组全空。覆盖 ORM UPDATE（含 save）、QuerySet.update、原生 SQL UPDATE，拒绝普通角色发放首发、缺账户或半填、改写或清空原账户及条款。用两个独立连接并发尝试发放与改写，验证只有一次受控更新成立且失败连接无法覆盖原字段。切换默认商户后仍用原账户查询。暂停旧 Worker、关闭闸门后再唤醒，确认无新权限，原权限可追踪，原受理截止后渠道拒绝首发。验证同一支付单号在同账户并发冲突、不同账户及环境可共存。用合成规则覆盖零位、两位、三位币种精确换算，并拒绝不支持币种、四位及以上有效小数、不满足增量及越界金额。在第一次报价、修订报价及 Order 持久化前验证 36/3 上下界、拒绝浮点和四位有效小数、精确接受 `10.1200` 并拒绝 `10.1201`。验证金额拒绝发生在数据库写入前，Adapter 拒绝时不写发送标记、不调用 Emulator。 |
| **2C.2 收款证据、消费与库存恢复** | 第 9.1 节时钟参数人工门禁通过后实施 M2，含收款证据、成功意图、授权、Reservation 级隔离 guard、Lua、核验账本和恢复。 | 注入失效租约迟到成功、证据提交后崩溃、另一笔 SUCCEEDED 占位、同账户单号冲突、同一收款跨订单并发归属冲突，以及 V1 拒绝部分或多笔 capture 聚合。旧 Worker 仅追加一次有效观测，无法修改状态、租约或账本。当前持有人拾回观测，无合法归属时保留冲突证据并阻断新尝试。以 ORM、QuerySet.update、原生 SQL 验证全部初始状态和矩阵组合、授权 UUID 及字段不可变、复合外键、两连接竞争授权、同事务授予授权并确认 APPLIED 被拒，业务终态拆分提交、缺失或错配核验记录及后续逆改被拒。验证所有释放、过期、批量扫描路径在 Redis I/O 前检查 PG DISPATCHING；所有 Lua 写分支检查 Redis guard；同 Reservation 被隔离而无关 Reservation 仍可操作。分别在 guard 写入后、CONSUMED 写入后、回执写入后和 ZREM 前用 SIGKILL 终止 Worker，验证 PG/Redis guard 保留、普通操作拒绝、无 APPLIED/PAID 且 stock 不变。覆盖 PG guard 已提交但 Redis guard 尚未写入、Redis guard 丢失、PG APPLIED 提交响应丢失、guard 清理失败及扫描器补清理。验证普通角色无法直接 INSERT、UPDATE 或 DELETE 核验记录，PUBLIC 无执行权限，在线和恢复角色不能调用对方入口。覆盖伪造来源、请求提供核验时间、搜索路径与临时对象旁路、无效规范版本或摘要，验证均不能写入假记录。 |
| **2C.3 调度、对账与人工补偿** | PUBLISHED 丢失拾回、收款观测扫描、旧租约接管、定时查询、发送排空及补偿队列。 | 注入 Broker 丢消息、查询不可用和普通未找到，保持 UNKNOWN 可恢复。验证关闸后已发放的请求仍可能被受理，权限关闭、受理排空和资金结清分别计量。重放迟到成功观测不新建补偿，原订单、替代订单和原释放回执保持原账。有授权的异常不会进入退款待办，库存扣减持续保留。 |
| **2C.4 集成演练与启用验收** | 隔离环境的 Beat、专用 Worker、Dispatcher、真实 PG/Redis 与 Provider Emulator，真实扣款开关继续关闭。 | 端到端通过 A–H，独立追溯账本、收款、库存回执及补偿。验证迁移正反向、旧数据、历史冲突审计、两道维护门、故障注入及全量业务回归。第 9.2 节的渠道能力与所有前置验收通过后，提交人工启用申请。 |

Stage 2C.1-R2 提前验收了真实最小权限 Worker、进程退出与已发布消息丢失后的原 UUID 拾回、重复扫描、租约接管、UNKNOWN 持久化查询和 Emulator 观测。R2.1 另验收真实 Worker 在 Broker 就绪前拒绝不合规角色、正常和丢失回复后的可核验 410，以及无充分证据时继续 UNKNOWN。2C.2 的正式确认与库存消费仍受原门禁。2C.3 保留正式渠道对账、跨阶段观测处理、运营排空和补偿；表中最小重投与 Emulator 对账已由 R2 覆盖。

### 截止线与恢复专项验收

| 故障注入 | 预期结果 |
| --- | --- |
| 渠道在截止前已收款，成功响应或查询结果在截止后才核验，无已提交授权 | 固化原收款时间与本地核验时间，确认 SUCCEEDED 和 COMPENSATION_REQUIRED。断言无 consume 调用、无 CONSUME 回执、无 PAID、无新增 `paid_at`，只有一个人工补偿待办。覆盖 Order 先到期而 Redis 仍 HELD、预留已 EXPIRED、预留已 RELEASED。现有终态和库存数量保持正确。 |
| 锁内有效采样在两条截止前，PG COMMIT 跨截止，首次 consume 也在截止后 | 已提交授权获胜。并发过期、释放及库存重建核对该授权后保留原扣减。首次执行及重放只接受原 UUID，最终以一次 PG 事务保存回执核验记录和三项状态，无额外归还。 |
| 拿锁后已到截止、任一采样等于截止、采样后回滚或 COMMIT 响应丢失 | 无已提交授权时禁止 consume，重新评估须重新采样。COMMIT 响应丢失时分别覆盖确认已提交与未提交。前者只推进原 UUID，后者在截止后进入无授权补偿。 |
| Redis 写成功但 PG 确认失败、局部缺失、全量丢失及 APPLIED 回执缺失 | 核验仍存在的 REDIS_EXECUTION 原始回执与执行时间。局部未决丢失及矛盾证据保留双门。全量丢失按原授权重放，APPLIED 回执缺失按权威账本重建，两者均记录 POSTGRES_REBUILD、原 UUID、批次与重建时间，不虚构在线执行时间。注入快照发布后、PG 核验前崩溃，验证完整证据可幂等补记。已存在批次但无对应操作、Reservation 错配、批次失败、未完成、未发布、快照核验未过、摘要或发布时间证据不符时，拒绝重建核验及 APPLIED，保持双门。逐阶段验证 stock、ZSET、原请求、核验记录、原 APPLIED 引用与三项 PG 终态。 |
| Redis 原子性及可重放边界 | 断言首次 consume 的首个写入是现有 Reservation Hash 的 guard 字段，随后才更新 CONSUMED、完整回执并移除 ZSET 成员，stock 不变。相同 UUID 且状态为 HELD、原 ZSET/证据完整时可继续；CONSUMED、完整回执和 ZSET 缺席时原样重放。仅缺 ZSET 成员、guard 与 PG 不匹配、Hash 已写但回执缺失、回执已写但 ZSET 尚未移除、错误 UUID、条款或原决策证据不符、回执残缺均不得补确认。 |
| Lua 运行时部分写入注入 | 在独立于生产脚本的隔离环境执行 A：Reservation guard 写入后终止 Worker；B：guard 与 CONSUMED Hash 写入后终止；C：回执写入后、ZREM 前终止；D：清理 guard 时终止。验证 Redis Lua 不回滚已写命令，PG DISPATCHING 与已写 Redis guard 均持续隔离同一 Reservation；释放、过期和重复消费均被拒绝，无关 Reservation 仍可操作。A 仅在 HELD、guard 同 UUID、原 ZSET 和证据完整时允许同 UUID 续办；其他部分组合必须核验或恢复。APPLIED/PAID 不提前出现，stock 不增加或重复扣减。PG APPLIED 提交前绝不清理 guard；提交后清理失败可幂等补做。仅命名空间级恢复使用双全局维护门。 |
| 回执规范化与历史兼容 | 同版本同内容的哈希稳定。伪造来源、时间或摘要时拒绝。新增版本后验证旧记录按旧版编码及哈希解析，数据库阻止替换版本、摘要或内容。 |
| 时钟偏差、样本年龄与 Provider 容差 | 用已批准配置覆盖每个阈值上下及等值、不可信或不可用时钟、锁等待导致样本过期、Redis 毫秒取整及任一时钟恰好等于截止。断言失去可信度时禁止新授权且保持 PREPARED。过期重采需分别覆盖可信新样本仍在截止前、恰好到截止、已过截止及始终取不到可信样本。已有合法授权只用原 UUID 恢复。验证 Provider 容差用于受理和排空，告警在批准边界触发。 |
| 收款与核验记录冲突 | 覆盖同一实际收款跨订单并发、空串、首尾空白、嵌入控制字符和无效渠道 ID，验证 Adapter 与数据库通用规则一致且拒绝悄悄转换。审计可追溯原始值、规范值与规则版本。覆盖账户或原 Key、金额或币种不符、部分及多笔 capture，包括多笔合计足额和其中一笔已足额。第二订单不得自动确认或消费。覆盖缺核验行、错 UUID 或 Reservation、错授权、直接篡改以及重建带伪造原执行时间，拒绝 APPLIED 并保留人工核查证据。 |

## 9. 人工裁决与渠道启用条件

### 9.1 已确定的裁决与待审事项

1. **截止裁决已确认。** 本地库存截止优先。截止后才获得可信收款且无已提交授权时保留收款并人工补偿。截止前有效采样且最终提交的授权沿原 UUID 继续执行。
2. **账本拟采用数据库级保护。** 渠道单号按稳定账户身份唯一，独立收款观测可在旧 Worker 租约失效后追加。成功意图按第 4.1 节矩阵和第 7.4 节约束推进。需要人工审查历史账户回填与 V1 终态约束覆盖的迁移方案。
3. **V1 补偿边界。** 已授权异常冻结并升级，无授权且确定无法交付的收款进入人工待办。待批准自动退款范围、人工待办权限、证据保存周期，以及未来是否引入带 Redis 栅栏的撤销协议。
4. **恢复 SLA 与维护范围。** 确定 UNKNOWN、待处理收款、Reservation 级消费隔离长期未收敛及全局库存维护的告警窗口与负责人，以及认定 Redis 库存命名空间全量丢失所需证据。重建回执来源、逐操作批次证据、guard 恢复与发布核验必须独立可审计。另需评审核验身份在执行与恢复进程间的权限隔离、批次证据保留方案及历史规范化版本支持。

**Stage 2C.2 开始前的人工决策门禁。** 以下参数均未确定，必须由 Max 批准并记录采样方法、适用渠道及边界语义后才能开始 2C.2。未获批准不得用默认值发放新授权。

| 参数 | 待确定内容及边界 |
| --- | --- |
| PostgreSQL 与 Redis 最大允许时钟偏差 | 待定。超出批准阈值或无法确认时钟可信度时禁止新授权。 |
| 授权采样最大年龄 | 待定。过期样本重新采样并重新判断两条截止；无法取得可信新样本时禁止授权。 |
| Provider 时钟容差 | 待定。用于验证渠道受理截止与排空；渠道时间不授予库存消费权。 |
| 时钟与授权迟滞告警阈值 | 待定。明确偏差、样本失效、连续采样失败与长时间授权未确认的告警规则及负责人。 |

任一有效样本等于截止时视为截止已到。已提交的有效授权保留原决策证据，仍可按原 UUID 恢复。

### 9.2 Adapter 启用前须验证的真实渠道合同

| 验证项 | 需要的渠道证据 |
| --- | --- |
| 账户与 ID 命名空间 | 渠道文档和隔离验证能确认 provider、环境、商户及子账户范围、收款 ID 长度和字符规则、是否存在合同允许的等价映射，支付单号和实际收款 ID 的稳定性、作用域及一对一关系。验证哪些终局结果足以证明一笔唯一足额收款。确认多笔及部分 capture 的标识和晚到追加语义，避免合并多笔资金事实。 |
| 幂等与查询 | 验证原账户和 UUID 的幂等范围、并发及迟到重放、参数变化拒绝、保留时限、按原 Key 找回单号、查询一致性，以及何时可获得终局未扣款证明。V1 可能已发送后默认只查询，同 Key 重发单独审批。 |
| 受理截止与收款终态 | 验证渠道能在受理端执行原绝对截止、时钟容差、撤销确认和排空语义。确认如何区分受理、授权、实际收款与终局未扣款，并可信核对响应来源及收款时间。Provider 收款时间用于审计。 |
| 金额、币种与补偿 | 逐账户验证支持币种、单位、精度、最小额、增量、上限与 API 表示，确认回复和查询可按同一规则逆换算。若批准退款，另行验证退款作用域、幂等、金额规则及终态查询。 |

Stage 2C.1 本机 Emulator 验收须由单独指令启动。其范围包括受控首发 INSERT/UPDATE 及并发、金额入库与逆换算、收款 ID 校验、原账户与原 Key 重试。模拟结果不能替代真实渠道合同，也不能证明独立 Redis/PG 核验角色或恢复在真实部署中的隔离已完成。

未经证实的渠道能力不得作为执行或补偿判断前提。渠道合同或证据不足时保持首次扣款关闭，已存在的未决记录沿原账户查询并升级人工。
