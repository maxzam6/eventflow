import json
import os
import re
import socket
import subprocess
from contextlib import ExitStack, contextmanager
from http.cookiejar import CookieJar
from pathlib import Path
from time import monotonic, sleep
from urllib.error import HTTPError
from urllib.parse import urlencode, urlsplit
from urllib.request import HTTPCookieProcessor, Request, build_opener, urlopen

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
    """Run local NGINX with fresh rate-limit zones and a test or Compose upstream."""
    config_dir = Path(__file__).resolve().parents[1] / "infra" / "nginx"

    @contextmanager
    def start(*, rate="30r/s", burst=90, connections=40, log_output=None, use_django=False):
        config = (config_dir / "local.conf").read_text()
        if not use_django:
            config = config.replace("server web:8000 resolve;", "server 127.0.0.1:8081;")
            config += """
server {
    listen 127.0.0.1:8081;
    access_log off;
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
        network_args = ["--network", "eventflow_default"] if use_django else []
        container = subprocess.check_output([
            "docker", "run", "--rm", "-d", "-p", "127.0.0.1::8080", *network_args,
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
            probe_path, probe_status = ("/accounts/session/", 403) if use_django else ("/", 204)
            deadline = monotonic() + 8
            while monotonic() < deadline:
                try:
                    if edge_request(base + probe_path, method="GET")[0] == probe_status:
                        break
                except OSError:
                    pass
                sleep(0.15)
            else:
                pytest.fail("Isolated NGINX integration container did not become ready")
            yield base
        finally:
            try:
                if log_output is not None:
                    logs = subprocess.run(
                        ["docker", "logs", container], capture_output=True, text=True,
                        timeout=5, check=True,
                    )
                    log_output.extend(logs.stdout.splitlines() + logs.stderr.splitlines())
            finally:
                subprocess.run(
                    ["docker", "rm", "-f", container], capture_output=True, timeout=10, check=True,
                )

    return start


def edge_request(url, headers=None, *, data=None, method="POST"):
    request = Request(url, data=data, headers=headers or {}, method=method)
    try:
        with urlopen(request, timeout=2) as response:
            return response.status, response.headers
    except HTTPError as response:
        with response:
            return response.code, response.headers


def test_nginx_auth_limits_are_independent_and_logs_exclude_credentials(limiter):
    logs = []
    canaries = ("query-canary", "password-canary", "cookie-canary", "authorization-canary")
    with limiter(log_output=logs) as base:
        for endpoint, allowed in (("login", 4), ("signup", 3)):
            url = f"{base}/accounts/{endpoint}/?next=/{canaries[0]}/"
            results = [
                edge_request(
                    url,
                    {"Cookie": f"sessionid={canaries[2]}", "Authorization": f"Bearer {canaries[3]}"},
                    data=urlencode({"password": canaries[1]}).encode(),
                )
                for _ in range(allowed + 1)
            ]
            assert [code for code, _ in results] == [204] * allowed + [429]
            assert results[-1][1].get_all("Cache-Control") == ["private, no-store"]
        assert edge_request(base + "/api/test/heartbeat/")[0] == 204

    for endpoint in ("login", "signup"):
        assert any(f'"route":"/accounts/{endpoint}/","status":429' in line for line in logs)
    logged_canaries = [canary for canary in canaries if any(canary in line for line in logs)]
    assert not logged_canaries


@pytest.mark.parametrize(
    ("endpoint", "form"),
    [
        ("login", {"username": "", "password": "invalid-test-password"}),
        ("signup", {"username": "", "password1": "too-short", "password2": "too-short"}),
    ],
)
def test_nginx_auth_forms_preserve_csrf(limiter, endpoint, form):
    with limiter(use_django=True) as base:
        opener = build_opener(HTTPCookieProcessor(CookieJar()))
        url = f"{base}/accounts/{endpoint}/"
        with opener.open(url, timeout=5) as response:
            assert response.status == 200
            assert response.headers.get_all("Cache-Control") == ["private, no-store"]
            html = response.read().decode()
        csrf = re.search(r'name="csrfmiddlewaretoken" value="([^"]+)"', html)
        assert csrf is not None

        with pytest.raises(HTTPError) as error:
            opener.open(url, data=urlencode(form).encode(), timeout=5)
        with error.value as response:
            assert response.code == 403

        data = urlencode({**form, "csrfmiddlewaretoken": csrf.group(1)}).encode()
        with opener.open(url, data=data, timeout=5) as response:
            assert response.status == 200
            assert 'class="errorlist' in response.read().decode()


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
