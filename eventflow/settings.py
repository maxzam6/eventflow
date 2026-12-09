import os
from pathlib import Path

from dotenv import load_dotenv
from redis.backoff import NoBackoff
from redis.retry import Retry

BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BASE_DIR / ".env")

SECRET_KEY = os.environ["DJANGO_SECRET_KEY"]
DEBUG = os.environ.get("DJANGO_DEBUG") == "1"
ALLOWED_HOSTS = os.environ.get("DJANGO_ALLOWED_HOSTS", "localhost,127.0.0.1,[::1]").split(",")

INSTALLED_APPS = [
    "django.contrib.admin",
    "django.contrib.auth",
    "django.contrib.contenttypes",
    "django.contrib.sessions",
    "django.contrib.messages",
    "django.contrib.staticfiles",
    "rest_framework",
    "accounts",
    "events",
    "waiting_room",
    "inventory",
    "purchases",
    "orders",
    "payments",
]

MIDDLEWARE = [
    "django.middleware.security.SecurityMiddleware",
    "django.contrib.sessions.middleware.SessionMiddleware",
    "django.middleware.common.CommonMiddleware",
    "django.middleware.csrf.CsrfViewMiddleware",
    "django.contrib.auth.middleware.AuthenticationMiddleware",
    "django.contrib.messages.middleware.MessageMiddleware",
    "django.middleware.clickjacking.XFrameOptionsMiddleware",
]

ROOT_URLCONF = "eventflow.urls"
WSGI_APPLICATION = "eventflow.wsgi.application"

TEMPLATES = [
    {
        "BACKEND": "django.template.backends.django.DjangoTemplates",
        "APP_DIRS": True,
        "OPTIONS": {
            "context_processors": [
                "django.template.context_processors.request",
                "django.contrib.auth.context_processors.auth",
                "django.contrib.messages.context_processors.messages",
            ],
        },
    },
]

DATABASES = {
    "default": {
        "ENGINE": "django.db.backends.postgresql",
        "NAME": os.environ["POSTGRES_DB"],
        "USER": os.environ["POSTGRES_USER"],
        "PASSWORD": os.environ["POSTGRES_PASSWORD"],
        "HOST": os.environ["POSTGRES_HOST"],
        "PORT": os.environ["POSTGRES_PORT"],
        "OPTIONS": {"connect_timeout": 5},
    },
}

WAITING_ROOM_REDIS_TIMEOUT = float(os.environ.get("WAITING_ROOM_REDIS_TIMEOUT", "1"))

REDIS_CACHE_OPTIONS = {
    "socket_connect_timeout": WAITING_ROOM_REDIS_TIMEOUT,
    "socket_timeout": WAITING_ROOM_REDIS_TIMEOUT,
    "retry": Retry(NoBackoff(), 0),
}

CACHES = {
    "default": {
        "BACKEND": "django.core.cache.backends.redis.RedisCache",
        "LOCATION": os.environ["DJANGO_CACHE_URL"],
        "KEY_PREFIX": "eventflow",
        "OPTIONS": REDIS_CACHE_OPTIONS,
    },
    "sessions": {
        "BACKEND": "django.core.cache.backends.redis.RedisCache",
        "LOCATION": os.environ.get("DJANGO_SESSION_CACHE_URL", "redis://127.0.0.1:56380/3"),
        "KEY_PREFIX": "eventflow",
        "OPTIONS": REDIS_CACHE_OPTIONS,
    },
}

SESSION_ENGINE = "django.contrib.sessions.backends.cache"
SESSION_CACHE_ALIAS = "sessions"
LOGIN_URL = "accounts:login"
LOGIN_REDIRECT_URL = "accounts:login"
LOGOUT_REDIRECT_URL = "accounts:login"

AUTH_PASSWORD_VALIDATORS = [
    {"NAME": f"django.contrib.auth.password_validation.{validator}"}
    for validator in (
        "UserAttributeSimilarityValidator",
        "MinimumLengthValidator",
        "CommonPasswordValidator",
        "NumericPasswordValidator",
    )
]

STATIC_URL = "static/"
DEFAULT_AUTO_FIELD = "django.db.models.BigAutoField"
USE_TZ = True
TIME_ZONE = "UTC"

CELERY_BROKER_URL = os.environ["CELERY_BROKER_URL"]
CELERY_TASK_IGNORE_RESULT = True
CELERY_BEAT_SCHEDULE = {
    "expire-due-reservations": {
        "task": "inventory.tasks.expire_due_reservations",
        "schedule": 15.0,
        "options": {"expires": 15},
    },
    "scan-inventory-initializations": {
        "task": "inventory.tasks.scan_inventory_initializations",
        "schedule": 15.0,
    },
}

# M2 is disabled unless this deployment explicitly selects an isolated Emulator generation.
PAYMENT_M2_LOCAL = os.environ.get("PAYMENT_M2_LOCAL") == "1"
PAYMENT_M2_GENERATION = os.environ.get("PAYMENT_M2_GENERATION", "")
PAYMENT_M2_REDIS_ADMIN_URL = os.environ.get("PAYMENT_M2_REDIS_ADMIN_URL", "")

PAYMENT_EMULATOR_ENABLED = os.environ.get("PAYMENT_EMULATOR_ENABLED") == "1"
PAYMENT_WORKER_DB_ROLE = os.environ.get("PAYMENT_WORKER_DB_ROLE", "")
PAYMENT_EMULATOR_PORT = int(os.environ.get("PAYMENT_EMULATOR_PORT", "56787"))
PAYMENT_EMULATOR_ACCOUNT = os.environ.get("PAYMENT_EMULATOR_ACCOUNT", "")
PAYMENT_EMULATOR_TIMEOUT_SECONDS = float(os.environ.get("PAYMENT_EMULATOR_TIMEOUT_SECONDS", "2"))
PAYMENT_EXECUTION_LEASE_SECONDS = int(os.environ.get("PAYMENT_EXECUTION_LEASE_SECONDS", "30"))
PAYMENT_EXECUTION_REDELIVERY_SECONDS = int(os.environ.get("PAYMENT_EXECUTION_REDELIVERY_SECONDS", "15"))
PAYMENT_QUERY_RETRY_BASE_SECONDS = int(os.environ.get("PAYMENT_QUERY_RETRY_BASE_SECONDS", "5"))
PAYMENT_QUERY_RETRY_MAX_SECONDS = int(os.environ.get("PAYMENT_QUERY_RETRY_MAX_SECONDS", "300"))

PAYMENT_OUTBOX_DISPATCH_ENABLED = os.environ.get("PAYMENT_OUTBOX_DISPATCH_ENABLED") == "1"
PAYMENT_OUTBOX_BATCH_SIZE = int(os.environ.get("PAYMENT_OUTBOX_BATCH_SIZE", "10"))
PAYMENT_OUTBOX_LEASE_SECONDS = int(os.environ.get("PAYMENT_OUTBOX_LEASE_SECONDS", "120"))
PAYMENT_OUTBOX_SOCKET_TIMEOUT_SECONDS = float(os.environ.get("PAYMENT_OUTBOX_SOCKET_TIMEOUT_SECONDS", "3"))
PAYMENT_OUTBOX_RETRY_BASE_SECONDS = int(os.environ.get("PAYMENT_OUTBOX_RETRY_BASE_SECONDS", "5"))
PAYMENT_OUTBOX_RETRY_MAX_SECONDS = int(os.environ.get("PAYMENT_OUTBOX_RETRY_MAX_SECONDS", "300"))
if PAYMENT_OUTBOX_DISPATCH_ENABLED:
    CELERY_BEAT_SCHEDULE["scan-payment-outbox"] = {
        "task": "payments.tasks.scan_payment_outbox",
        "schedule": 15.0,
        "options": (
            {"expires": 15, "queue": "payment_execution"} if PAYMENT_EMULATOR_ENABLED else {"expires": 15}
        ),
    }

if PAYMENT_M2_LOCAL and PAYMENT_EMULATOR_ENABLED:
    CELERY_BEAT_SCHEDULE["scan-payment-fulfillment"] = {
        "task": "payments.tasks.scan_payment_fulfillment",
        "schedule": 15.0,
        "options": {"expires": 15, "queue": "payment_fulfillment"},
    }

WAITING_ROOM_REDIS_URL = os.environ.get("WAITING_ROOM_REDIS_URL", "redis://127.0.0.1:56380/2")
WAITING_ROOM_REDIS_PREFIX = os.environ.get("WAITING_ROOM_REDIS_PREFIX", "eventflow:wr").removesuffix(":v3").removesuffix(":v2").removesuffix(":v1")
WAITING_ROOM_ADMISSION_RATE = float(os.environ.get("WAITING_ROOM_ADMISSION_RATE", "5"))
WAITING_ROOM_BUCKET_CAPACITY = int(os.environ.get("WAITING_ROOM_BUCKET_CAPACITY", "10"))
WAITING_ROOM_MAX_ACTIVE_SESSIONS = int(os.environ.get("WAITING_ROOM_MAX_ACTIVE_SESSIONS", "100"))
WAITING_ROOM_WAITING_IDLE_TTL = int(os.environ.get("WAITING_ROOM_WAITING_IDLE_TTL", "90"))
WAITING_ROOM_MAX_WAITING_DURATION = int(os.environ.get("WAITING_ROOM_MAX_WAITING_DURATION", "86400"))
WAITING_ROOM_EVENT_CACHE_TTL = int(os.environ.get("WAITING_ROOM_EVENT_CACHE_TTL", "5"))
WAITING_ROOM_EVENT_CACHE_LOCK_TTL_MS = int(os.environ.get("WAITING_ROOM_EVENT_CACHE_LOCK_TTL_MS", "2000"))
WAITING_ROOM_EVENT_CACHE_WAIT_MS = int(os.environ.get("WAITING_ROOM_EVENT_CACHE_WAIT_MS", "250"))
WAITING_ROOM_ACTIVE_LEASE_TTL = int(os.environ.get("WAITING_ROOM_ACTIVE_LEASE_TTL", "600"))
WAITING_ROOM_MAX_ACTIVE_DURATION = int(os.environ.get("WAITING_ROOM_MAX_ACTIVE_DURATION", "1800"))
WAITING_ROOM_DISPATCH_BATCH_LIMIT = int(os.environ.get("WAITING_ROOM_DISPATCH_BATCH_LIMIT", "100"))
WAITING_ROOM_MAX_WAITING_SESSIONS = int(os.environ.get("WAITING_ROOM_MAX_WAITING_SESSIONS", "10000"))
WAITING_ROOM_REPLAY_TTL = int(os.environ.get("WAITING_ROOM_REPLAY_TTL", "3600"))
WAITING_ROOM_RETRY_AFTER = int(os.environ.get("WAITING_ROOM_RETRY_AFTER", "15"))

INVENTORY_REDIS_URL = os.environ.get("INVENTORY_REDIS_URL", "redis://127.0.0.1:56380/4")
INVENTORY_REDIS_TIMEOUT = float(os.environ.get("INVENTORY_REDIS_TIMEOUT", "1"))
INVENTORY_RESERVATION_TTL_SECONDS = int(os.environ.get("INVENTORY_RESERVATION_TTL_SECONDS", "900"))

LOGGING = {
    "version": 1,
    "disable_existing_loggers": False,
    "handlers": {"waiting_room": {"class": "logging.StreamHandler"}},
    "loggers": {
        "waiting_room": {"handlers": ["waiting_room"], "level": "INFO", "propagate": False},
    },
}


ORDER_PAYMENT_TTL = int(os.environ.get("ORDER_PAYMENT_TTL", "600"))

TICKET_PRICE_CURRENCY = os.environ.get("TICKET_PRICE_CURRENCY", "")
OPEN_EXCHANGE_RATES_APP_ID = os.environ.get("OPEN_EXCHANGE_RATES_APP_ID", "")
