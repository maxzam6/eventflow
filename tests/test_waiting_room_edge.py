import json
import os
import socket
import subprocess
from contextlib import ExitStack, contextmanager
from pathlib import Path
from time import monotonic, sleep
from urllib.parse import urlsplit
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest


@pytest.fixture
def edge_url():
    url = os.environ.get("WAITING_ROOM_EDGE_URL")
    if not url:
        pytest.skip("Start the edge profile and set WAITING_ROOM_EDGE_URL")
    return url.rstrip("/")


def test_nginx_static_cache_policy(edge_url):
    with urlopen(f"{edge_url}/waiting-room/?event=sample", timeout=5) as response:
        html = response.read().decode()
        assert response.status == 200
        assert "s-maxage=120" in response.headers["Cache-Control"]
        assert "/waiting-room/assets/waiting-room.v3.js" in html
        assert "Content-Security-Policy" in response.headers

    for asset in ("waiting-room.v1.css", "waiting-room.v3.js"):
        with urlopen(f"{edge_url}/waiting-room/assets/{asset}", timeout=5) as response:
            assert response.status == 200
            assert "max-age=31536000" in response.headers["Cache-Control"]
            assert "immutable" in response.headers["Cache-Control"]


def test_nginx_proxies_personalized_api_with_no_store(edge_url):
    request = Request(f"{edge_url}/api/v1/events/missing-edge-smoke-test/waiting-room/join/",
                      method="POST", headers={"Idempotency-Key": "a" * 32})
    with pytest.raises(HTTPError) as error:
        urlopen(request, timeout=5)
    with error.value as response:
        assert response.code == 403
        assert response.headers.get_all("Cache-Control") == ["private, no-store"]
        assert json.load(response) == {"code": "LOGIN_REQUIRED"}


@pytest.fixture
def limiter(edge_url, tmp_path):
    """Run the local edge configuration with isolated zones and a loopback upstream."""
    config_dir = Path(__file__).resolve().parents[1] / "infra" / "nginx"

    @contextmanager
    def start(*, rate="30r/s", burst=90, connections=40):
        config = (config_dir / "local.conf").read_text()
        config = config.replace("server web:8000 resolve;", "server 127.0.0.1:8081;")
        config += """
server {
    listen 127.0.0.1:8081;
    location / {
        add_header X-Test-Forwarded-CF $http_cf_connecting_ip;
        return 204;
    }
}
"""
        (tmp_path / "default.conf").write_text(config)
        (tmp_path / "limits.conf").write_text(
            (config_dir / "limits.conf").read_text().replace("rate=30r/s;", f"rate={rate};")
        )
        routes = (config_dir / "routes.conf").read_text()
        routes = routes.replace("burst=90", f"burst={burst}")
        routes = routes.replace("limit_conn waiting_api_connections 40;",
                                f"limit_conn waiting_api_connections {connections};")
        routes = routes.replace("    limit_conn_log_level notice;", """
    limit_conn_log_level notice;
    add_header X-Test-Req $limit_req_status always;
    add_header X-Test-Conn $limit_conn_status always;""")
        (tmp_path / "routes.conf").write_text(routes)
        container = subprocess.check_output([
            "docker", "run", "--rm", "-d", "-p", "127.0.0.1::8080",
            "--mount", f"type=bind,source={tmp_path},target=/etc/nginx/eventflow,readonly",
            "--mount", f"type=bind,source={tmp_path / 'default.conf'},"
                       "target=/etc/nginx/conf.d/default.conf,readonly",
            "nginx:1.28-alpine",
        ], text=True, timeout=15).strip()
        try:
            address = subprocess.check_output(
                ["docker", "port", container, "8080/tcp"], text=True, timeout=5,
            ).strip()
            base = f"http://{address}"
            deadline = monotonic() + 8
            while monotonic() < deadline:
                try:
                    if edge_request(base + "/")[0] == 204:
                        break
                except OSError:
                    pass
                sleep(0.15)
            else:
                pytest.fail("Isolated NGINX integration container did not become ready")
            yield base
        finally:
            subprocess.run(
                ["docker", "rm", "-f", container], capture_output=True, timeout=10, check=True,
            )

    return start


def edge_request(url, headers=None):
    request = Request(url, headers=headers or {}, method="POST")
    try:
        with urlopen(request, timeout=2) as response:
            return response.status, response.headers
    except HTTPError as response:
        with response:
            return response.code, response.headers


@pytest.mark.parametrize("spoof_cf", [False, True], ids=["same-ip", "spoofed-cf-ip"])
def test_nginx_limit_req_rejects_same_ip_burst(limiter, spoof_cf):
    with limiter(rate="1r/s", burst=2) as base:
        results = [
            edge_request(
                base + "/api/test/",
                {"CF-Connecting-IP": f"203.0.113.{index}"} if spoof_cf else {},
            )
            for index in range(1, 9)
        ]
    assert results[0][0] == 204
    rejected = [headers for status, headers in results if status == 429]
    assert rejected
    assert all(headers["X-Test-Req"] == "REJECTED" for headers in rejected)
    assert all(headers["Cache-Control"] == "private, no-store" for headers in rejected)
    assert all("X-Test-Forwarded-CF" not in headers for status, headers in results if status == 204)


def test_nginx_limit_conn_counts_requests_with_complete_headers(limiter):
    with limiter(connections=2) as base:
        address = urlsplit(base)
        with ExitStack() as clients:
            for _ in range(2):
                conn = clients.enter_context(socket.create_connection((address.hostname, address.port), timeout=2))
                body_response = clients.enter_context(conn.makefile("rb"))
                conn.sendall(
                    b"POST /api/test/ HTTP/1.1\r\nHost: localhost\r\n"
                    b"Content-Length: 1024\r\nExpect: 100-continue\r\n\r\n"
                )
                # NGINX has read the complete headers and is waiting for each request body.
                assert body_response.readline().startswith(b"HTTP/1.1 100 ")
            code, headers = edge_request(base + "/api/test/")
            assert code == 429
            assert headers["X-Test-Conn"] == "REJECTED"
            assert headers["X-Test-Req"] == "PASSED"

        deadline = monotonic() + 2
        while monotonic() < deadline:
            if edge_request(base + "/api/test/")[0] == 204:
                break
            sleep(0.05)
        else:
            pytest.fail("NGINX did not release the connection slots")


def test_nginx_limiting_allows_regular_polling(limiter):
    with limiter(rate="1r/s", burst=2) as base:
        for index in range(3):
            if index:
                sleep(1.1)
            code, headers = edge_request(base + "/api/test/heartbeat/")
            assert code == 204
            assert headers["X-Test-Req"] == "PASSED"
            assert headers["X-Test-Conn"] == "PASSED"
