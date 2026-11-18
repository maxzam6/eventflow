# Phase 0 环境与验收

检查日期为 2026-11-19（Asia/Shanghai）。项目位于 WSL Ubuntu-24.04 的 `/home/zheng/django_proj`。Windows 可通过 `\\wsl.localhost\Ubuntu-24.04\home\zheng\django_proj` 访问。

## 环境检查

| 项目 | 初检状态 | 发现和处理结果 |
| --- | --- | --- |
| Windows / WSL | 已经可用 | Windows 11 家庭中文版 25H2，x64，Build 26200。默认 WSL 2 发行版为 Ubuntu-24.04（24.04.4 LTS）；另有 Ubuntu-20.04 已停止，Docker Desktop 的发行版在运行。 |
| Python | 已经可用 | WSL Python 3.12.3，用于 EventFlow。Windows 有 Miniconda 3.13.12 和独立 CPython 3.12.6。 |
| pip | 已经可用 | WSL 用户目录 pip 26.1。Windows Miniconda pip 26.0.1。依赖由 uv 管理。 |
| uv | WSL 尚未安装 | Windows 已有 uv 0.13.9。WSL 在 `~/.local/bin` 用户级安装同版 uv，无需 sudo 或修改系统配置。 |
| Git | 已经可用 | WSL Git 2.43.0，Windows Git 2.50.1。项目在 WSL 初始化了独立的 `main` 分支。 |
| Docker CLI / Engine | 已经可用 | Windows 和默认 WSL 都能连接 29.9.3 Docker Engine，实际查询的 Docker 引擎 ID 一致。 |
| Docker Compose | 已经可用 | Windows 和 WSL 均为 v5.7.0，已通过独立项目启动、停止和重启。 |
| Docker Desktop / WSL 集成 | 已经可用 | Docker Desktop 运行中，默认 WSL 发行版的 `docker` 能实际访问 Engine。 |
| PostgreSQL 容器 | 已经可用 | 现有 `postgres:17` 镜像已复用。EventFlow 独立实例为 17.11，映射到 `127.0.0.1:55434`。 |
| Redis 容器 | 已经可用 | Docker 已有其他项目的 Redis 容器。EventFlow 单独拉取并启动 `redis:7.2-alpine`，版本 7.2.17，映射到 `127.0.0.1:56380`。 |
| VS Code | 已经可用 | Windows CLI 为 1.146.0，已安装 WSL 扩展。检查时没有活动的 VS Code 窗口或工作目录。 |
| Codex 工作目录 | 已配置的路径有问题，执行已绕过 | 会话登记的 Windows 路径 `D:\Django_proj` 已不存在。按用户指定的 `~/django_proj`，使用现有的空 WSL 目录执行。 |
| GitHub CLI | 已经可用 | Windows 已登录 GitHub，WSL 可调用 `gh.exe` 使用该会话。 |

## 启动开发环境

在 **Ubuntu-24.04 WSL shell** 中运行。当前机器上已生成 `.env`，从新克隆开始时才执行下面的生成步骤。生成器以独占方式创建文件，若 `.env` 已存在会报错，原文件会保留。

```bash
cd ~/django_proj
export PATH="$HOME/.local/bin:$PATH"

umask 077
python3 - <<'PY'
from pathlib import Path
from secrets import token_hex

sample = Path(".env.example").read_text(encoding="utf-8")
local = sample.replace("DJANGO_SECRET_KEY=\n", f"DJANGO_SECRET_KEY={token_hex(32)}\n")
local = local.replace("POSTGRES_PASSWORD=\n", f"POSTGRES_PASSWORD={token_hex(24)}\n")
with Path(".env").open("x", encoding="utf-8") as env_file:
    env_file.write(local)
PY
```

```bash
uv sync --locked
docker compose up -d --wait
uv run --locked python manage.py check
uv run --locked python manage.py migrate --noinput
uv run --locked pytest
```

- Compose 项目名为 `eventflow`，独立数据库和角色同名，数据卷为 `eventflow_postgres_data` 和 `eventflow_redis_data`。两个服务的宿主机端口均绑定到回环地址。Redis 的 `/0` 用于 Celery broker，`/1` 用于 Django 缓存。
- docker compose 与 Django 都读取项目根目录的 `.env`；Django 默认优先采用进程中已设置的同名变量。改 Redis 端口时同步调整 `CELERY_BROKER_URL` 和 `DJANGO_CACHE_URL`。PostgreSQL 镜像只在数据卷首次初始化时使用 `POSTGRES_PASSWORD` 设置数据库密码。
- 如需在 VS Code 打开项目，从 WSL 目录运行 `code .`。如果 Codex 仍尝试进入失效的 D 盘目录，可在应用里重新打开 WSL 项目路径。

## 实际验收

| 检查 | 实测结果 |
| --- | --- |
| 锁文件和虚拟环境 | `uv sync --locked` 成功，解释器是项目的 `.venv/bin/python`，Python 3.12.3。 |
| Django 和 DRF | 实际导入 Django 5.2.19、DRF 3.16.1，`manage.py check` 为 0 项问题。 |
| PostgreSQL | 容器通过健康检查，`psql` 查询返回 `eventflow` 和 PostgreSQL 17.11。 |
| Django 连接与迁移 | Django 用 TCP 连接项目库，查询返回 `eventflow`。应用 `contenttypes`、`auth`、`admin`、`sessions` 共 18 条内置迁移，`migrate --check` 通过。 |
| Redis | 容器通过健康检查，`redis-cli ping` 返回 `PONG`，Django 缓存实际写入并读回了短期键。 |
| Celery | Celery 5.6.3 连上 Redis；启动一个临时 WSL worker，指定节点通过 broker 返回 `pong` 后退出。 |
| pytest | pytest 8.4.2 实际通过 1 项测试，查询 PostgreSQL 测试库中迁移后的用户表。默认 `--reuse-db` 保留独立测试库 `test_eventflow`。 |
| Compose 停止与重启 | `docker compose stop` 后两个容器均为 `Exited (0)`；再次 `up -d --wait` 后两项健康，`django_migrations` 仍为 18 条，Redis 再次返回 `PONG`。 |
| Locust | 可选组实际运行 `uv run --locked --group load locust --version`，返回 2.47.0。压测脚本随业务接口设计。 |

常用命令：

```bash
docker compose ps
docker compose exec -T postgres psql -U eventflow -d eventflow -Atc 'SELECT current_database(), version()'
docker compose exec -T redis redis-cli ping
uv run --locked celery -A eventflow worker --pool=solo --loglevel=INFO
docker compose stop
```

验收后保留两个 Compose 服务运行，便于继续开发。Phase 0 验收无需人工安装或系统配置。
