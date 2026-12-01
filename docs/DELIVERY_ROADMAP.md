# EventFlow 交易闭环交付路线图

起点为功能分支 `feat/authenticated-admission-v2` 的 `83c0a95`。当前购买请求已经验证用户准入，记录幂等请求，并在 Redis 预占库存。PostgreSQL 保存原始请求结果和 Reservation 当前状态。库存初始化使用 Celery Worker 和 Beat。[库存实现与恢复说明](INVENTORY.md)

| 顺序 | 模块 | 本模块的交付证据 | 开始前需确认 |
| --- | --- | --- | --- |
| 1 | Reservation Lifecycle | 自动发现到期预留，归还库存并同步台账。在真实 Redis 与 PostgreSQL 上验证重复执行、并发、进程中断、积压分批消化及终态保护。 | 已批准并交付。由现有恢复命令核验并协调已归还库存但尚未记账的到期预留。 |
| 2 | 购买快照与 Order System | 先交付 PurchaseRequest 的不可变版本链和服务端报价，再交付订单创建与查询。 | Order 在进入支付流程时绑定确切的 PurchaseRequest 版本。订单生命周期和取消规则在启动 Order 实现前确认。 |
| 3 | Payment Integration | 可发起支付、查询处理状态、幂等接收回调，并区分结果未知与明确失败。 | 支付渠道或模拟方式、支付时限、是否设置预留宽限期、迟到回调的处理。 |
| 4 | Transactional Outbox | 将业务提交与待投递事件关联。用发布前后崩溃、重复投递及消费者重启验证可靠性。 | 前序模块中需要可靠投递的事件及其消费方。 |
| 5 | Payment Reconciliation | 对账能识别未确认支付和重复收款。用重试与中断测试验证已批准的补偿路径。 | 权威对账来源、退款条件、自动处理与人工处理的边界。 |
| 6 | Final Hardening | 在可复现的突发流量、依赖故障和恢复演练中记录吞吐、延迟、错误率、积压及库存对账结果，形成部署说明。 | 验收负载、运行环境与恢复目标。 |

每个模块以一次独立交付为单位。核对基线，运行针对性测试及回归测试，审查约束、状态转换与故障路径，再提交并核验远端 SHA。下一模块经用户确认后启动。

## 第一个模块的检查结果

- 每个票种的 Redis expiry ZSET 已支持按 Redis TIME 有界读取。Lua 只对已到期的 HELD 执行过期归还，保留终态收据。
- `expire_reservation()` 和 `release_reservation()` 已在 PostgreSQL 锁住对应预留，复用 Lua 并持久化终态。请求表的原始 HELD 结果仍用于幂等重放。
- Beat 每 15 秒运行过期扫描。Worker 从 PostgreSQL 最多选取 100 条到期的 HELD 记录，覆盖 Redis 已移除 ZSET 成员但台账写入中断的情况。
- 若补扫先执行，Worker 根据现有 Redis 终态补记 PostgreSQL。若恢复先执行，恢复命令在独占锁下验证到期事实、请求收据、预留内容、到期索引及票种余量。两种顺序都已通过真实 Redis 与 PostgreSQL 回归测试。
