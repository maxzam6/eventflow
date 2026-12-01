# PurchaseRequest 版本与报价

PurchaseRequest 保存用户基于一笔现有 Reservation 提交的购买快照。InventoryRequest 继续保存准入后的库存幂等结果，并用于库存的重放与恢复。Reservation 继续保存库存状态和截止时间。一笔 Reservation 可关联多个 PurchaseRequest 版本。

## 接口

两个接口均使用 Django 登录 Session 和 CSRF 校验。每次 POST 携带 `Idempotency-Key`，值为小写标准格式的 UUID。

| 操作 | 路径 | JSON 请求体 |
| --- | --- | --- |
| 创建初始版本 | `/api/v1/reservations/<reservation_id>/purchase-requests/` | `{"target_currency": "USD"}` |
| 复制指定版本或重新报价 | `/api/v1/purchase-requests/<request_id>/revisions/` | `{"target_currency": "EUR"}` 或 `{}` |

空对象沿用指定版本的目标币种。基于历史版本提交时，服务会复制原始商品快照和币种选择，然后重新报价。新版本的 `previous_request_id` 指向提交时被取代的 CURRENT，`source_request_id` 指向用户指定的版本。初始版本的两个字段为 null。版本按 Reservation 从 1 编号。

新建返回 201，使用同一幂等键并提交相同来源和目标币种时返回 200 及原版本。重放可查询已过期的原报价，并用 `quote_expired` 标记。重新报价应提交新幂等键。请求涉及别人的预留或版本时返回 404。

| HTTP | 业务错误 |
| --- | --- |
| 400 | `INVALID_REQUEST`（如提交金额、汇率或其他未声明字段）、`UNSUPPORTED_CURRENCY` |
| 403 | `LOGIN_REQUIRED` 或 CSRF 校验失败 |
| 404 | `RESERVATION_NOT_FOUND` 或 `PURCHASE_REQUEST_NOT_FOUND` |
| 409 | `IDEMPOTENCY_CONFLICT`、`PURCHASE_REQUEST_EXISTS`、`PURCHASE_VERSION_CONFLICT`、`RESERVATION_EXPIRED`、`RESERVATION_INACTIVE` 或 `INVENTORY_CHANGE_REQUIRED` |
| 503 | `QUOTE_UNAVAILABLE`、`INVENTORY_STATE_CONFLICT`、`INVENTORY_PAUSED` 或 `INVENTORY_UNAVAILABLE` |

## 服务端报价

在部署环境中将 `TICKET_PRICE_CURRENCY` 设置为现有票种价格实际使用的币种。创建首次快照时，服务读取该配置和 TicketType 单价。后续版本使用已锁定的原始快照。票种和数量由 Reservation 决定。

当前接受 AUD、CAD、CHF、CNY、EUR、GBP、HKD、JPY、KRW、KWD、SGD、USD。金额以 Decimal 存储并在 JSON 中作为字符串返回。服务先计算整单金额，再用 `ROUND_HALF_UP` 舍入到目标币种的最小货币单位。跨币汇率按 12 位小数保存和计算。[ISO 4217 货币代码](https://www.iso.org/iso-4217-currency-codes.html)

同币报价直接使用恒等换算。跨币通过 Open Exchange Rates `latest.json` 拉取 USD 基准报价，以「目标币每 USD / 原币每 USD」计算交叉汇率。部署时从服务端密钥配置注入 `OPEN_EXCHANGE_RATES_APP_ID`，请求通过 HTTPS 认证头发送。若密钥缺失、供应商出错、数据无效或超过两小时，跨币请求返回 `QUOTE_UNAVAILABLE`。[供应商报价接口](https://docs.openexchangerates.org/reference/latest-json) · [认证文档](https://docs.openexchangerates.org/reference/authentication)

报价截止取签发后五分钟、Reservation 截止时间和供应商数据有效期三者的最早值。同币报价只受前两项约束。快照同时保存供应商数据时间和本次报价签发时间。过期版本仍保留原金额。新报价仍要求 Reservation 有效，供应商请求失败时保留先前版本状态。

## 持久化与并发

服务先校验用户归属和已有幂等记录，再在事务外获取汇率。随后在现有库存恢复锁保护下，对 Reservation 加行锁，复查幂等和库存状态。Redis Lua 只读取预留、到期索引和 Redis TIME。核对通过后，在一个 PostgreSQL 事务内将原 CURRENT 更新为 SUPERSEDED 并插入新版本。

数据库约束保证每笔 Reservation 的版本号、幂等键和 CURRENT 唯一。触发器保护快照、阻止重新激活，并要求新版本链接同一 Reservation 的前序版本。PurchaseRequest 历史和报价保存在 PostgreSQL。

后续 Order 应在用户进入支付流程时引用选定的 PurchaseRequest UUID，沿用该版本的金额。PaymentAttempt 应关联 Order 并独立记录每次尝试。支付中的改价需先处理原支付尝试。
