FROM ghcr.io/astral-sh/uv:0.13.9 AS uv
FROM python:3.12-slim

WORKDIR /app
COPY --from=uv /uv /bin/uv
COPY pyproject.toml uv.lock .python-version ./
RUN uv sync --locked --no-dev
COPY manage.py ./
COPY eventflow ./eventflow
COPY accounts ./accounts
COPY events ./events
COPY waiting_room ./waiting_room
COPY inventory ./inventory
COPY purchases ./purchases
COPY orders ./orders
COPY payments ./payments
CMD ["/app/.venv/bin/python", "manage.py", "runserver", "0.0.0.0:8000", "--noreload"]
