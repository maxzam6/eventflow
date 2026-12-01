# PurchaseRequest 数据库完整性

Stage 1.1 通过 PostgreSQL 约束保护购买快照关联及版本链。购买条款仍由各版本保存，库存状态和过期仍由 Reservation 管理。

| 数据库约束 | 保证 |
| --- | --- |
| `purchase_reservation_identity_fk` | `(reservation_id, user_id, ticket_type_id, quantity)` 必须匹配同一条 Reservation。有购买快照引用时，PostgreSQL 拒绝修改预留的这些身份字段。 |
| `purchase_ticket_event_fk` | `(ticket_type_id, event_id)` 必须匹配 TicketType 的活动。有购买快照引用时，PostgreSQL 拒绝将该票种移到另一活动。Reservation 的活动经票种推导。 |
| `purchase_current_required` | 当一条 CURRENT 被置为 SUPERSEDED 时，约束触发器在事务提交前检查该 Reservation 仍有 CURRENT。 |

迁移 `purchases.0002_purchase_integrity` 创建两组复合外键所需的唯一目标键。票价、币种和汇率属于版本快照，可以按报价规则变化。修改 Reservation 的库存状态，包括过期，仍可进行。

没有创建过 PurchaseRequest 的 Reservation 允许零个 CURRENT。已有部分唯一索引保证最多一个 CURRENT。现有触发器要求新版本以 CURRENT 插入，并拒绝删除版本、修改快照和重新激活历史版本。因此只需对 CURRENT 退休这一转换延迟检查。服务继续锁定 Reservation，在同一个事务内将旧版本置为 SUPERSEDED 并插入新 CURRENT。提交失败会回滚整个版本切换。

## 迁移与审计

迁移在同一事务内锁定相关三张表，检查历史关联和每条非空版本链，再安装约束。若发现错误，失败日志会列出不匹配的 PurchaseRequest ID 及缺少唯一 CURRENT 的 Reservation ID，记录由操作方核实。部署安排在允许这三张表短暂阻塞的窗口。反向迁移按依赖顺序移除此阶段的触发器、复合外键和唯一目标键，历史版本及第一个迁移建立的保护继续保留。

本阶段使用直接 ORM 写入验证数据库约束，并使用独立 PostgreSQL 连接验证并发改版和预留字段更新。约束只覆盖购买快照的引用和版本完整性。新版本的库存有效性和实时报价仍由各自的服务检查。
