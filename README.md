# EventFlow

EventFlow 是一个基于 Django REST Framework 的活动票务后端，覆盖排队、库存预留、下单、取消、超时释放与模拟支付。它重点处理两类问题：开票时如何控制进入交易系统的请求量，以及订单和库存只更新了一半时如何恢复。

**核心组件**　PostgreSQL 存储订单和库存预留记录，Redis 管理实时余票与排队状态，Celery 负责异步任务。支付实验使用本地模拟服务。

## 从一次订单取消看库存恢复

用户在最后一秒取消订单，后台过期任务也在尝试释放同一张票。即使两者按顺序取得数据库行锁，等待期间也可能越过预留截止时间。系统在 Redis 中用 Lua 再次核对截止时间，将过期的预留交给到期流程处理。

如果 Redis 已经归还余票，数据库提交却失败，直接重复加票会让库存偏大。系统先在 PostgreSQL 记录唯一的释放请求。恢复时核对回执，按预留记录在临时键中重建库存，校验通过后再原子替换。

| 场景 | 设计与验证 |
| --- | --- |
| 开票流量激增 | [排队与准入](docs/WAITING_ROOM.md)分别约束放行速率和同时购票人数，限制单个会话的最长占用时间。 |
| 取消和到期并发 | [库存恢复设计](docs/ORDER_RELEASE_RECOVERY.md)说明释放记录和重建规则。[并发测试](tests/test_order_cancellation_concurrency.py)覆盖并发取消、超时竞争和提交后响应丢失。 |
| 消息派发中断 | [事务发件箱](docs/PAYMENT_OUTBOX.md)把支付请求和待发消息写入同一事务。租约到期后可重新派发，消费者需按请求编号去重。 |
| 已受理但尚未取消 | [订单压测脚本](perf/k6/scenarios/orders.js)对 HTTP 202 做有限轮询，确认订单终态后再统计取消结果。 |

## 订单场景的连接复用实验

在隔离环境中固定 2 个 Gunicorn 同步工作进程和 10 个 k6 虚拟用户，仅改变 Django 数据库连接的最大复用时长。每组运行 165 秒，订单场景包含预留、报价、下单、查询和取消，不触发支付。

| 观测项 | 每次请求后关闭 | 最多复用 60 秒 |
| --- | ---: | ---: |
| HTTP 请求数 | 7,763 | 8,010 |
| PostgreSQL 新建会话数 | 7,763 | 6 |
| HTTP 请求耗时 P95 | 130.13 ms | 44.94 ms |

每种配置各测一轮。P95 统计该场景中所有 HTTP 请求的耗时，整笔订单的完成时间和线上容量需要单独测量。测试结束后用[一致性检查脚本](perf/k6/tools/check_convergence.py)核对订单、库存和异步任务状态。运行方法和隔离要求见 [k6 测试说明](perf/k6/README.md)。

票务建模与库存一致性设计参考了 [pretix 源码调研](docs/PRETIX_RESEARCH.md)。

## 本地开发

在 WSL Ubuntu 中按[环境文档](docs/ENVIRONMENT.md#启动开发环境)生成本地配置后运行：

```bash
uv sync --locked
docker compose up -d --wait
uv run --locked python manage.py migrate --noinput
uv run --locked pytest
```

本地等候室入口及演示活动的准备步骤见 [Waiting Room V1](docs/WAITING_ROOM.md#local-setup)。

## 项目文档

- [Waiting Room V1](docs/WAITING_ROOM.md) — 当前实现、Redis Key、API、测试和观测。
- [CDN 与 NGINX 部署](docs/CDN_DEPLOYMENT.md) — 本地代理、静态缓存规则和生产源站保护。
- [库存与预约过期](docs/INVENTORY.md) — 预占、过期任务和恢复。
- [PurchaseRequest 与服务端报价](docs/PURCHASE_REQUESTS.md) — 购买快照、版本链和换算。
- [Order 创建与查询](docs/ORDERS.md) — 锁价、幂等、订单期限和安全替换。
- [交付路线图](docs/DELIVERY_ROADMAP.md) — 模块范围、验收证据和待决事项。
- [初步架构](docs/INITIAL_ARCHITECTURE.md) — 运行基线、五层研究方向和验收思路。
- [业务范围](docs/BUSINESS_SCOPE.md) — 流程、异常语义及 MVP 边界。
- [工程决策](docs/ENGINEERING_DECISIONS.md) — 待决问题、候选方案、成本和验证依据。
- [技术栈与版本](docs/TECH_STACK.md) — 已配置依赖与实测版本。
- [环境与验收](docs/ENVIRONMENT.md) — 开发机配置、启动命令和 Phase 0 验收记录。
