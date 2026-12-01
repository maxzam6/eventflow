# EventFlow

**High-Concurrency Event Ticketing & Resource Allocation System**

面向突发流量场景的高并发活动票务交易与资源调度系统。

EventFlow 研究热门活动开售时如何保护后端、控制进入交易链路的流量，并在库存紧张时保证分配准确。项目将用可运行的售票流程验证预约、订单、模拟支付、取消、超时释放和候补分配，覆盖重复请求、任务失败、过载及恢复。

已完成 Phase 0 环境验收。**Phase 1 Waiting Room V1** 面向单个热门活动的突发流量。等待页面以带抖动的 POST 心跳保留 FIFO 位置，GET 状态只读；Redis 共享 Event 元数据缓存减少 PostgreSQL 查询。当前功能分支已实现用户准入绑定、库存预占与到期释放。订单、支付与性能验收列在交付路线图中。MVP 沿用 Django 单体与 DRF，以 PostgreSQL 为交易数据源，并使用 Redis、Celery、Docker Compose、pytest 和 Locust。首轮交付的重点是可运行、可压测、能说明设计取舍。

pretix 是票务模型和资源一致性的主要参考之一。入口流量与故障恢复还会参考电商秒杀、托管等待室和高流量 Web 服务的工程案例。EventFlow 按自身业务与实测结果选择做法。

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
- [pretix 源码调研](docs/PRETIX_RESEARCH.md) — 票务模型、资源锁和候补的上游实现及其借鉴建议。
- [技术栈与版本](docs/TECH_STACK.md) — 已配置依赖与实测版本。
- [环境与验收](docs/ENVIRONMENT.md) — 开发机配置、启动命令和 Phase 0 验收记录。
