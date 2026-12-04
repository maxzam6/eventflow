# 订单释放意图与库存恢复

先提交 PostgreSQL 释放意图。每个 Order 只允许一条记录，操作 UUID 全局唯一。内部服务 coordinate_release_intent 按以下状态执行。

| 状态 | 行为 |
| --- | --- |
| PREPARED | 意图已提交。首次执行在接触 Redis 前提交 DISPATCHING。 |
| DISPATCHING | Redis 操作可能已执行。普通重试只返回该状态，过期流程则跳过释放仍未决的预留。用 rebuild_inventory --confirm 收敛。 |
| APPLIED | 核验 UUID 后，PostgreSQL 在同一事务提交 Reservation RELEASED 和 Order CANCELLED。 |
| REJECTED | 释放被过期或其他终态抢先。Lua 确认截止时间已过时，意图同时持久化 rejection_reason = DEADLINE_PASSED。其他拒绝和历史记录可保留空值。 |

共享会话 Advisory Lock 覆盖首次执行的两个提交。Reservation 行锁串行化到期和释放。过期先于释放派发时，Reservation EXPIRED、Order 从 PENDING_PAYMENT 转为 EXPIRED 和已有 PREPARED 释放意图转为 REJECTED 在同一 PostgreSQL 事务提交。Order RECONCILING 保留原状态。迁移将旧 PENDING 意图按结果不明处理，并同步已有过期预留的订单状态。

带操作 UUID 的释放在 Lua 内核对预留和到期索引，再使用 Redis TIME 判断预留截止时间。达到截止时间时，Lua 返回 DEADLINE_PASSED，库存和预留保持原样。协调器核验结果并提交 REJECTED，退出原事务和共享会话锁后，调用正常过期流程。订单付款截止时间不参与此判断。重试同一 UUID 时，带 DEADLINE_PASSED 的拒绝会继续交接。若预留仍为 HELD，则调用正常过期流程。只有同时确认预留和订单均为 EXPIRED，才返回过期完成结果。如果过期尚未开始，用户重试、自动过期或库存重建都可以接续。如果过期意图已进入 DISPATCHING，库存重建负责收敛。同步调用和重试未确认过期时会报错，释放意图仍为 REJECTED。

## 恢复

rebuild_inventory --check 预览库存基线和未决意图。--confirm 在独占锁和两道维护门保护下重建基线。已有释放回执须通过操作 UUID、原始请求、预留身份、到期索引及余量核验。带 UUID 的新版释放把 Lua 判定使用的 Redis TIME 毫秒值保存为 release_decision_at_ms，同一操作的幂等回执保留原值。未决释放回执必须有合法的整数时间，且严格早于预留截止时间。DISPATCHING 以 PostgreSQL 库存基线重放，不沿用 Redis 旧库存计数。Redis 全量丢失后使用同一基线。已到期且缺乏可靠释放证据的预留按过期结算。

恢复将已核验的释放回执和原 UUID 直接纳入重建计划，包括恢复开始时预留已经到期的情况。其他需要重放的操作使用原 Lua 和 UUID 在临时 Redis 键上执行。无释放回执的重放如果跨过截止时间，恢复保留维护门，重新执行时按过期结算。临时重放通过回执、库存和到期索引校验后，正式快照用一次 Redis 事务发布。复核正式快照后提交 PostgreSQL 结果。临时键带有 TTL。已经归还的库存可能在故障窗口中被其他预留占用，此时仅允许临时基线为负，重放后的正式快照必须满足容量约束。

恢复在独占锁内先清除 PostgreSQL 暂停标记，最后移除 Redis 维护键。解除 Redis 门报错时重新关闭可达的维护门。解除动作若已执行但失去应答，正式快照和 PostgreSQL 提交均已核验。运维可重新执行恢复。

旧版 APPLIED 释放以已经提交的 PostgreSQL 终态为准。重建会保留仍然存在且有效的时间证据；历史回执或全量数据丢失导致字段缺失时，重建不补造时间。旧版 DISPATCHING 释放若存在缺少时间证据的回执，--check 会报出预留和操作 UUID 并要求人工协调。--confirm 遇到同一情况会保持两道维护门关闭，不发布快照或将订单结算为 CANCELLED。

## 版本切换

1. 停止旧版 Beat，排空并停止旧版 Worker，同时停止仍可能派发旧版释放的进程。
2. 审计旧版 DISPATCHING 释放。在 Worker 和 Beat 停止期间应用新版数据库迁移，确保新版恢复命令可以读取拒绝原因字段。
3. 执行新版 rebuild_inventory --check。对缺少可信时间证据的回执人工核对权威记录及库存影响，在通过保守恢复流程前保持暂停。禁止补造时间证据。
4. 确认待协调记录已处理后，先启用新版 Worker，再启用 Beat。

## 自动过期意图

自动库存到期由 ReservationExpiryIntent 记录。每笔 Reservation 最多一条过期意图，操作 UUID 为主键。

| 状态 | 行为 |
| --- | --- |
| DISPATCHING | 会话级共享 Advisory Lock 下锁定 Reservation，核对 Redis 身份、数量、截止时间和到期索引。按 Redis TIME 确认已到期后，先提交 PostgreSQL 意图，再调用 Lua。 |
| APPLIED | Lua 在一次操作中核对预留和到期索引、归还库存，并写入原 UUID 与 EXPIRE 类型的回执。验证后，在同一 PostgreSQL 事务提交 Reservation、Order 和意图的结果。 |
| REJECTED | 保留给已确认失败的终态竞争。主动释放先获得执行权时，过期会在创建意图前退出。 |

共享 Advisory Lock 覆盖意图提交、Redis I/O 和最终 PostgreSQL 提交。释放和过期都按 Reservation 行锁串行化。一侧 DISPATCHING 时另一侧不能执行 Redis 终态写入。释放仍为 PREPARED 时，过期可以获胜并拒绝该释放意图。PENDING_PAYMENT 订单随预留转为 EXPIRED，RECONCILING 订单保留原状态。

Redis 调用失败、响应丢失或数据库确认失败时，过期意图保留 DISPATCHING。普通到期任务返回 EXPIRY_RECOVERY_REQUIRED，由库存恢复协调。恢复从 PostgreSQL 台账重建扣减基线，在隔离键上用同一 UUID 重放 Lua，再检查回执、库存余额和到期索引。两种意图的结果都在正式 Redis 快照复核后提交。任何回执或余额核验失败会保持两道维护门关闭。

pending_expiry_intents 报告待恢复的过期意图。reconciled_expiry_intents 在 --check 中报告拥有已验证回执的未决过期意图，在 --confirm 中报告本次提交的重放数量。APPLIED 回执可由 PostgreSQL 重建 UUID 和 EXPIRE 类型。旧版无意图的 EXPIRED 记录沿原流程恢复。滚动部署时先停用仍在运行旧版过期逻辑的 worker，再应用库存迁移并启动新版 worker。
