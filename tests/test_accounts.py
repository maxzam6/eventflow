from uuid import uuid4

import pytest
from django.contrib.auth import SESSION_KEY, get_user_model
from django.contrib.sessions.backends.cache import SessionStore
from django.contrib.sessions.models import Session
from django.core.cache import caches
from django.test import Client
from django.urls import reverse
from redis import Redis

pytestmark = pytest.mark.django_db

PASSWORD = "Slate-Canopy-lake-73"


@pytest.fixture(autouse=True)
def redis_sessions(settings):
    prefix = f"eventflow:test:auth:{uuid4().hex}"
    original = settings.CACHES["sessions"]
    settings.CACHES = {
        **settings.CACHES,
        "sessions": {**original, "KEY_PREFIX": prefix},
    }
    with Redis.from_url(original["LOCATION"]) as redis:
        redis.ping()
        try:
            yield redis
        finally:
            own_keys = list(redis.scan_iter(match=f"{prefix}:*"))
            if own_keys:
                redis.unlink(*own_keys)


@pytest.fixture
def user():
    return get_user_model().objects.create_user(username="samplebuyer", password=PASSWORD)


def credentials(user, **fields):
    return {"username": user.get_username(), "password": PASSWORD, **fields}


def signup_data(password=PASSWORD):
    return {"username": "newbuyer", "password1": password, "password2": password}


def stored_session_key(client, settings):
    session = SessionStore(session_key=client.cookies[settings.SESSION_COOKIE_NAME].value)
    return session.session_key, caches["sessions"].make_key(session.cache_key)


def test_signup_creates_django_user_with_hashed_password_and_csrf(settings):
    client = Client(enforce_csrf_checks=True)
    url = reverse("accounts:signup")
    page = client.get(url)
    assert b'name="csrfmiddlewaretoken"' in page.content
    assert client.post(url, signup_data()).status_code == 403

    response = client.post(url, {
        **signup_data(),
        "csrfmiddlewaretoken": client.cookies[settings.CSRF_COOKIE_NAME].value,
    })
    assert response.status_code == 302
    assert response.url == reverse("accounts:login")
    user = get_user_model().objects.get(username="newbuyer")
    assert user.password != PASSWORD
    assert user.check_password(PASSWORD)


def test_signup_rejects_password_that_fails_django_validation(client):
    response = client.post(reverse("accounts:signup"), signup_data("123"))
    assert response.status_code == 200
    codes = {error.code for error in response.context["form"].errors.as_data()["password2"]}
    assert {"password_too_short", "password_entirely_numeric"} <= codes
    assert not get_user_model().objects.filter(username="newbuyer").exists()


def test_login_authenticates_on_following_request(client, user):
    login_url = reverse("accounts:login")
    response = client.post(login_url, credentials(user))
    assert response.status_code == 302
    assert response.url == login_url

    page = client.get(login_url)
    assert page.wsgi_request.user.pk == user.pk
    assert b'action="/accounts/logout/"' in page.content


def test_incorrect_password_does_not_authenticate(client, user, settings):
    response = client.post(reverse("accounts:login"), credentials(user, password="incorrect"))
    assert response.status_code == 200
    assert response.context["form"].non_field_errors().as_data()[0].code == "invalid_login"
    assert settings.SESSION_COOKIE_NAME not in client.cookies


def test_login_session_is_persisted_in_redis_db_3(client, user, settings, redis_sessions):
    response = client.post(reverse("accounts:login"), credentials(user))
    assert response.status_code == 302
    session_key, redis_key = stored_session_key(client, settings)

    assert settings.SESSION_ENGINE == "django.contrib.sessions.backends.cache"
    assert settings.SESSION_CACHE_ALIAS == "sessions"
    assert redis_sessions.connection_pool.connection_kwargs["db"] == 3
    assert redis_sessions.get(redis_key) is not None
    assert redis_sessions.ttl(redis_key) > 0
    assert SessionStore(session_key=session_key).load()[SESSION_KEY] == str(user.pk)
    assert not Session.objects.filter(session_key=session_key).exists()
    with Redis.from_url(settings.CACHES["default"]["LOCATION"]) as default_redis:
        assert not default_redis.exists(redis_key)


def test_logout_requires_csrf_post_and_destroys_the_old_session(user, settings, redis_sessions):
    client = Client(enforce_csrf_checks=True)
    client.force_login(user)
    login_url = reverse("accounts:login")
    logout_url = reverse("accounts:logout")
    session_key, redis_key = stored_session_key(client, settings)
    assert redis_sessions.exists(redis_key)

    assert client.get(logout_url).status_code == 405
    assert client.post(logout_url).status_code == 403
    assert redis_sessions.exists(redis_key)

    client.get(login_url)
    response = client.post(logout_url, {
        "csrfmiddlewaretoken": client.cookies[settings.CSRF_COOKIE_NAME].value,
    })
    assert response.status_code == 302
    assert response.url == login_url
    assert not redis_sessions.exists(redis_key)

    replay = Client()
    replay.cookies[settings.SESSION_COOKIE_NAME] = session_key
    assert not replay.get(login_url).wsgi_request.user.is_authenticated


def test_login_requires_csrf_and_accepts_valid_token(user, settings):
    client = Client(enforce_csrf_checks=True)
    url = reverse("accounts:login")
    page = client.get(url)
    assert b'name="csrfmiddlewaretoken"' in page.content
    assert client.post(url, credentials(user)).status_code == 403

    token = client.cookies[settings.CSRF_COOKIE_NAME].value
    response = client.post(url, credentials(user, csrfmiddlewaretoken=token))
    assert response.status_code == 302
    assert client.get(url).wsgi_request.user.is_authenticated


def test_login_preserves_safe_next(client, user):
    url = reverse("accounts:login")
    next_path = "/admin/?source=sale"
    page = client.get(url, {"next": next_path})
    assert b'name="next" value="/admin/?source=sale"' in page.content

    response = client.post(url, credentials(user, next=next_path))
    assert response.status_code == 302
    assert response.url == next_path


def test_login_does_not_redirect_to_external_next(client, user):
    url = reverse("accounts:login")
    response = client.post(url, credentials(user, next="https://example.invalid/"))
    assert response.status_code == 302
    assert response.url == url
