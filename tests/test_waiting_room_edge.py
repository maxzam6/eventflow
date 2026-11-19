import json
import os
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
        assert "/waiting-room/assets/waiting-room.v1.js" in html
        assert "Content-Security-Policy" in response.headers

    for kind in ("css", "js"):
        with urlopen(f"{edge_url}/waiting-room/assets/waiting-room.v1.{kind}", timeout=5) as response:
            assert response.status == 200
            assert "max-age=31536000" in response.headers["Cache-Control"]
            assert "immutable" in response.headers["Cache-Control"]


def test_nginx_proxies_personalized_api_with_no_store(edge_url):
    request = Request(f"{edge_url}/api/v1/events/missing-edge-smoke-test/waiting-room/join/",
                      method="POST", headers={"Idempotency-Key": "a" * 32})
    with pytest.raises(HTTPError) as error:
        urlopen(request, timeout=5)
    with error.value as response:
        assert response.code == 404
        assert response.headers.get_all("Cache-Control") == ["private, no-store"]
        assert "detail" in json.load(response)
