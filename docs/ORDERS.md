# Order 创建与查询

Stage 2A 在用户进入支付流程时，以确切的 PurchaseRequest 版本创建 Order。一笔 Reservation 可以关联多个 PurchaseRequest 版本，一个版本最多有一笔 Order。历史顺序可沿 PurchaseRequest 的 `previous_request_id` 追溯。

## API

| 方法与路径 | 行为 |
| --- | --- |
| `POST /api/v1/purchase-requests/<request_id>/orders/` | 从该版本创建订单。请求体为空或 `{}`。新建返回 201，重放返回原 Order 和 200。 |
| `GET /api/v1/orders/` | 列出当前用户订单，从最近创建开始。默认每页 20 条，使用 `limit` 和 `offset`。 |
| `GET /api/v1/orders/<order_id>/` | 查询当前用户的订单，包含购买版本摘要、锁定的金额和币种，以及 Reservation ID。 |

所有接口使用 Django Session。创建要求有效的 CSRF token。其他用户的订单或购买版本按 404 处理。金额以十进制字符串返回。

PurchaseRequest UUID 是天然幂等键。客户端可以附带小写规范 UUID 的 `Idempotency-Key`，作用域为该 PurchaseRequest。带键重试沿用原键。不带键时，重复创建始终返回已有订单。对已有订单使用不同的显式键返回 `ORDER_ALREADY_EXISTS`。已提交的订单可在报价过期后重放，响应反映订单当前状态。

| HTTP | 业务错误 |
| --- | --- |
| 400 | `INVALID_REQUEST`（如提交金额、币种或状态） |
| 403 | `LOGIN_REQUIRED` 或 CSRF 校验失败 |
| 404 | `PURCHASE_REQUEST_NOT_FOUND` 或 `ORDER_NOT_FOUND` |
| 409 | `PURCHASE_REQUEST_NOT_CURRENT`、`QUOTE_EXPIRED`、`RESERVATION_EXPIRED`、`RESERVATION_NOT_HELD`、`ACTIVE_ORDER_EXISTS`、`ORDER_ALREADY_EXISTS` 或 `ORDER_CREATION_CONFLICT` |
| 503 | `INVENTORY_PAUSED`、`INVENTORY_STATE_CONFLICT`、`INVENTORY_UNAVAILABLE` 或 `DATABASE_UNAVAILABLE` |

## 事务、锁价与替换

新建请求在现有库存协调锁下锁定 Reservation 与指定购买版本，校验归属、CURRENT、报价期限和预留期限。Redis 只读检查预留记录、到期索引和 Redis TIME。Order 直接保存购买版本的最终金额和目标币种。报价过期或产生新版本后，原订单仍可通过确切版本读取锁定条款。

PostgreSQL 的一对一关系限制每个购买版本最多有一笔订单。复合外键保证 Order 的版本、Reservation、金额和币种与 PurchaseRequest 同一行一致。触发器保护订单身份、关联和锁定条款。部分唯一约束为每个 Reservation 限制一笔会阻止新交易的 Order，涵盖 `PENDING_PAYMENT`、`RECONCILING`、`PAID` 或已记录 `paid_at` 的订单。

旧订单只有在状态为 `PENDING_PAYMENT` 且 `paid_at` 为空时可以替换。Stage 2A 的订单只有创建和替换入口。替换在同一个事务内将旧订单设为 `SUPERSEDED`，再插入新订单。失败时整个事务回滚，旧订单与预留继续保留。库存释放仍由 Reservation 生命周期单独管理。未来接入 PaymentAttempt 时，必须在同一 Reservation 锁保护下核验支付尝试及未知结果后才允许替换。

## 订单期限

`ORDER_PAYMENT_TTL` 单位为秒，默认 600。订单期限取创建时间加该配置与 Reservation 截止的较早值。购买报价必须在建单时有效。已建订单依据自己的期限和锁价数据。Stage 2A 保存订单期限，订单状态的超时转换属于后续模块。
