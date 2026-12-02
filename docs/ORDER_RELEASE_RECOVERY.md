# 订单释放意图与库存恢复

先提交 PostgreSQL 释放意图。每个 Order 只允许一条记录，操作 UUID 全局唯一。内部服务 coordinate_release_intent 按以下状态执行。

| 状态 | 行为 |
| --- | --- |
| PREPARED | 意图已提交。首次执行在接触 Redis 前提交 DISPATCHING。 |
| DISPATCHING | Redis 操作可能已执行。普通重试只返回该状态，库存到期扫描也跳过此预留。用 rebuild_inventory --confirm 收敛。 |
| APPLIED | 核验 UUID 后，PostgreSQL 在同一事务提交 Reservation RELEASED 和 Order CANCELLED。 |
| REJECTED | 释放被过期或其他终态抢先。 |

共享会话 Advisory Lock 覆盖首次执行的两个提交。Reservation 行锁串行化到期和释放。到期获胜时，Reservation EXPIRED、Order 从 PENDING_PAYMENT 转为 EXPIRED 和意图 REJECTED 在同一 PostgreSQL 事务提交。Order RECONCILING 保留原状态。迁移将旧 PENDING 意图按结果不明处理，并同步已有过期预留的订单状态。

## 恢复

rebuild_inventory --check 预览库存基线和未决意图。--confirm 在独占锁和两道维护门保护下重建基线。已有释放回执须通过操作 UUID、原始请求、预留身份、到期索引及余量核验。DISPATCHING 以 PostgreSQL 库存基线重放，不沿用 Redis 旧库存计数。Redis 全量丢失后使用同一基线。已到期且缺乏可靠释放证据的预留按过期结算。

恢复使用原 Lua 和 UUID 在临时 Redis 键上重放，核对回执、库存和到期索引后，正式快照用一次 Redis 事务发布。复核正式快照后提交 PostgreSQL 结果。临时键带有 TTL。已经归还的库存可能在故障窗口中被其他预留占用，此时仅允许临时基线为负，重放后的正式快照必须满足容量约束。

恢复在独占锁内先清除 PostgreSQL 暂停标记，最后移除 Redis 维护键。解除 Redis 门报错时重新关闭可达的维护门。解除动作若已执行但失去应答，正式快照和 PostgreSQL 提交均已核验。运维可重新执行恢复。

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
