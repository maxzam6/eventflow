# 订单释放意图与库存恢复

订单释放由两个内部服务调用协调。先用 `record_release_intent(order_id, operation_id)` 提交 PostgreSQL 意图，然后用 `coordinate_release_intent(operation_id)` 执行或重试。每笔 Order 保存一个操作 UUID。意图有 `PENDING`、`APPLIED` 和 `REJECTED` 三种状态。一个未决意图会阻止旧订单被替换。

协调按库存 Advisory Lock、Reservation、Order、意图的顺序加锁。首次 Redis 释放在同一个 Lua 操作中恢复库存、移除到期索引，并在终态记录中保存 `operation_id`。同 UUID 重试读取已有回执。不同 UUID 得到释放冲突。过期或消费先成功时，取消意图被拒绝，Order 不会变为 CANCELLED。只有核验归属后的 RELEASED 回执能让 PostgreSQL 在同一事务中记录 Reservation RELEASED、Order CANCELLED 和意图 APPLIED。

普通库存过期扫描遇到带 UUID 的 RELEASED 回执时，保留 PostgreSQL 记录交给意图协调，避免只记账 Reservation 而遗留订单。InventoryRequest 继续保存原始预占结果。

## 恢复

`rebuild_inventory --check` 报告 `reconciled_releases` 和 `pending_releases`。在独占锁下，恢复仅接受与合法意图、原始库存请求、预留 ID 和数量、截止时间、到期索引及实存余量一致的回执。已有 APPLIED 意图的操作 UUID 可从 PostgreSQL 恢复。若核验或写入失败，`--confirm` 保持维护门关闭，修复问题后可重新运行。

如果 Redis 库存命名空间全量丢失，`--confirm` 先从 PostgreSQL 重建并验证库存基线。没有回执的 PENDING 意图仍保留，库存按重建时有效的 HELD 记录扣留。待写入重新开放后，使用同一操作 UUID 调用内部协调服务。若库存已先过期，协调将拒绝该意图。若仍是 HELD，Lua 执行释放并生成新回执，随后 PostgreSQL 提交结果。
