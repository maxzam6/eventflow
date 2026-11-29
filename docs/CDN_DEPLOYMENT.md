# Cloudflare CDN 与 NGINX 部署

Cloudflare 是外部 CDN。在本地验证里，浏览器直接访问 NGINX。生产示例需要真实域名、证书和源站防火墙，当前分支没有配置任何 Cloudflare 账号或域名，也无需提供 API Token。等候室的排队和准入由 EventFlow 的 Django 和 Redis 实现。

## 缓存规则

| 路径 | 规则 |
| --- | --- |
| 精确路径 `/waiting-room/` | 允许 HTML 缓存。NGINX 返回 `public, max-age=60, s-maxage=120`，Edge TTL 为 120 秒或采用同一短策略。HTML 为共享内容，活动 slug 由浏览器从 URL 读取。 |
| `/waiting-room/assets/waiting-room.v1.css` 与 `waiting-room.v3.js` | 缓存一年并使用 `immutable`。变更文件内容时发布新版本名，更新 HTML 和允许缓存的路径，再清理旧 HTML 缓存。 |
| `/api/`、`/accounts/`、`/admin/`、订单、结算和其他动态路径 | 设置 Cloudflare Cache Rules 为 Bypass cache。生产规则仅允许上述精确静态路径进入缓存，检查其他通配规则不会覆盖动态绕过。 |

Waiting Room 的 JSON 和 NGINX API 错误响应带 `Cache-Control: private, no-store`。源站保留该头。禁止通过 Cache Everything、Edge TTL 覆盖或 Workers 缓存任何排队位置、准入凭证或订单结果。检查 CDN 日志和请求抓包配置没有收集 `Authorization`、`X-Queue-Ticket` 或 `Idempotency-Key`。上线后从域名发请求，分别核对 HTML 和资源的缓存结果，以及 API 的 bypass/dynamic 行为。 [Cloudflare Cache Rules](https://developers.cloudflare.com/cache/how-to/cache-rules/)

## NGINX

本地使用 `infra/nginx/local.conf` 和共享的 `limits.conf`、`routes.conf`。NGINX 监听宿主机回环端口 58080，反代 Compose 网络内的 `web:8000`，并从只读挂载读取静态文件。本地配置以连接对端 IP 为准，传给 Django 前清除 `CF-Connecting-IP`，客户端自报该头不会改变限流键。

API 入口使用每 IP 30 请求/秒、90 burst 和 40 个并发连接，结合超时与 1 MiB 请求体限制。调整前用实际访问分布测量 NAT 共享 IP 的影响。NGINX `limit_req` 使用 **Leaky Bucket** 控制边缘请求速率；Redis 的 **Token Bucket** 按活动控制授予准入资格的速率。两层还需要分别监测。 [NGINX limit_req](https://nginx.org/en/docs/http/ngx_http_limit_req_module.html) · [NGINX limit_conn](https://nginx.org/en/docs/http/ngx_http_limit_conn_module.html)

生产部署使用 `infra/nginx/cloudflare.conf.example` 作为独立站点配置。将 `server_name`、证书和 Django 上游替换为实值，使用生产 WSGI 服务器，禁用 Django DEBUG，配置 `DJANGO_ALLOWED_HOSTS`，并放置共享路由、限流配置及静态文件。本地 Docker profile 内的 `runserver` 只用于验证。生产使用 Cloudflare Full (strict) 和有效源站证书。

本轮浏览器改用 `POST heartbeat`，默认每 15–20 秒续期一次。部署时应更新静态 JS 的缓存路径并清理旧 HTML 缓存，避免浏览器继续使用旧匿名协议。登录页、会话响应和 API 应始终绕过 CDN 缓存。现有 `/api/` 默认限流参数保持原值；集成测试用独立 NGINX 容器验证突发、并发连接、伪造头和正常心跳。

源站的 Redis 使用 AOF 和 `noeviction`。多个逻辑库共用一个 Redis 实例，容量或故障会影响缓存与准入。写入失败时 Django 返回明确的 503。持久化、恢复和 v3 迁移限制见 [Waiting Room 文档](WAITING_ROOM.md#redis-key-model)。

登录与注册按客户端 IP 使用两个独立的 `limit_req` 区域。`/accounts/login/` 为 10 请求/分钟、burst 3。`/accounts/signup/` 为 3 请求/分钟、burst 2。GET 和 POST 均计入各自额度，超限返回 429。共享访问日志记录路径、状态和耗时，省略查询参数、请求体和认证请求头。上述阈值仅用于本地验证，生产前需要按 NAT 共享 IP 和可信代理的真实客户端 IP 重新评估。

## PostgreSQL 连接池

购买请求协调和库存恢复的 advisory lock 依赖同一个 PostgreSQL 后端会话。部署时使用直连 PostgreSQL，或将这些连接指向 PgBouncer 的 `pool_mode = session`。PgBouncer Transaction Pooling 不受支持，Django 的 autocommit 检查无法识别池化模式。 [库存连接要求](INVENTORY.md#postgresql-connection-pooling) · [PgBouncer 连接池模式](https://www.pgbouncer.org/features.html)

## 源站与可信 IP

1. 在源站的防火墙或安全组中仅允许 Cloudflare 官方 IPv4 和 IPv6 段访问公开 HTTPS 端口。管理入口按独立规则接入。检查暴露的 IPv4、IPv6 和 DNS 记录都无法绕过边缘。可进一步评估 Authenticated Origin Pulls。
2. 在可信环境从 Cloudflare 官方列表生成 NGINX include。示例命令把验证后的内容写到当前目录，部署时由操作方安装到 `/etc/nginx/cloudflare/real-ip-ranges.conf`：

   ```bash
   curl -fsS https://www.cloudflare.com/ips-v4 -o cloudflare-ipv4.txt
   curl -fsS https://www.cloudflare.com/ips-v6 -o cloudflare-ipv6.txt
   python3 - <<'PY' > real-ip-ranges.conf
   from ipaddress import ip_network
   from pathlib import Path

   for version in (4, 6):
       networks = [ip_network(line) for line in Path(f"cloudflare-ipv{version}.txt").read_text().splitlines() if line.strip()]
       if not networks or any(network.version != version or network.prefixlen == 0 for network in networks):
           raise ValueError(f"Invalid Cloudflare IPv{version} ranges")
       for network in networks:
           print(f"set_real_ip_from {network};")
   PY
   ```

3. 复核网段差异，同时更新防火墙和 NGINX include，通过 `nginx -t` 后 reload。生产只在连接对端可信时使用 `CF-Connecting-IP`。验证非 Cloudflare 来源即使手写该头也不能访问源站，来自边缘的访问才按真实访客 IP 统计。定期跟踪官方网段变动。 [Cloudflare 官方网段](https://www.cloudflare.com/ips/) · [Cloudflare 源站保护](https://developers.cloudflare.com/fundamentals/concepts/cloudflare-ip-addresses/) · [NGINX real_ip](https://nginx.org/en/docs/http/ngx_http_realip_module.html)
