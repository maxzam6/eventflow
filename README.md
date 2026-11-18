# EventFlow

EventFlow 是一个基于 Django 的活动票务资源调度与候补系统。当前处于 **Phase 0**，仓库包含可运行的开发环境和待审阅的架构草案。

在 WSL Ubuntu 中按[环境文档](docs/ENVIRONMENT.md#启动开发环境)生成本地配置后运行：

```bash
uv sync --locked
docker compose up -d --wait
uv run --locked python manage.py migrate --noinput
uv run --locked pytest
```

- [环境检查、配置与验收记录](docs/ENVIRONMENT.md)
- [pretix 源码调研](docs/PRETIX_RESEARCH.md)
- [EventFlow 初步架构](docs/INITIAL_ARCHITECTURE.md)
- [技术栈与版本](docs/TECH_STACK.md)
