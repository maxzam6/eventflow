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
