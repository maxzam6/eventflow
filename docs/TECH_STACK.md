# 技术栈

## 本期基线

| 组件 | 范围 / 镜像 | 本机验证 | 用途和选择理由 |
| --- | --- | --- | --- |
| Python / uv | `.python-version` 选 3.12，`uv.lock` 锁定依赖 | Python 3.12.3 / uv 0.13.9 | 复用 Ubuntu 24.04 的 Python，使用项目内虚拟环境。 |
| Django | `>=5.2,<5.3` | 5.2.19 | 按项目要求使用 5.2 LTS，锁定在兼容补丁系列。 |
| Django REST Framework | `>=3.16,<3.17` | 3.16.1 | 3.16 官方支持 Django 5.2；API 负责鉴权、序列化和 HTTP 响应。 |
| PostgreSQL / psycopg | `postgres:17` / `psycopg[binary]>=3.2,<4` | 17.11 / 3.3.9 | 复用已有镜像，使用独立实例作为权威数据源；二进制驱动免去本机编译依赖。 |
| Redis | `redis:7.2-alpine` | 7.2.17 | 缓存和 Celery broker。选择官方仍支持的 7.2 系列，使用项目独立数据卷和 AOF。 |
| Celery | `celery[redis]>=5.6,<5.7` | 5.6.3 | 后台执行与重试。Phase 0 已配置 broker 并实测 worker 通信。计划任务留待业务状态机实现后配置。 |
| Docker Compose | Compose YAML | v5.7.0 | 负责启动、停止、健康检查和持久化；Django 与 worker 在 WSL 虚拟环境运行。 |
| pytest / pytest-django | `>=8.4,<9` / `>=4.11,<5` | 8.4.2 / 4.14.0 | 使用真实 PostgreSQL 测试库，以便后续测试事务、锁和约束。 |
| Locust | 可选 `load` 组 `>=2.40,<3` | 2.47.0 | 在票务 API 可用后测试热门票种、发售峰值和超时重试。 |

`uv sync --locked` 使用仓库锁文件复现 Python 依赖版本。Compose 镜像标签跟随对应系列的补丁，表中的容器版本是本次实测值。Locust 通过 `uv run --locked --group load locust --version` 启用；常规开发环境安装 `dev` 组即可。

## 官方版本依据

- Python 与 PostgreSQL 驱动的支持范围见 [Django 5.2 发布说明](https://docs.djangoproject.com/en/5.2/releases/5.2/) 和 [Django 5.2 数据库文档](https://docs.djangoproject.com/en/5.2/ref/databases/)。
- Django 5.2 兼容声明见 [DRF 3.16 公告](https://www.django-rest-framework.org/community/3.16-announcement/)。
- Redis 版本支持与许可见 [Redis 版本管理](https://redis.io/docs/latest/operate/oss_and_stack/install/version-mgmt/) 和 [Redis 许可证](https://redis.io/legal/licenses/)。
