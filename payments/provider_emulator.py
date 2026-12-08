"""Loopback-only fake provider. Its SQLite ledger is separate from the EventFlow database."""

import argparse
import json
import re
import sqlite3
from contextlib import closing
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from decimal import Decimal, localcontext
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from uuid import UUID, uuid4

from purchases.quotes import validate_locked_amount


PROVIDER = "eventflow-emulator"
ENVIRONMENT = "local"
CONVERSION_VERSION = "emulator-v1"
UNITS = {"EUR": 2, "JPY": 0, "KWD": 3, "USD": 2}
ACCOUNT_PATTERN = re.compile(r"[a-z][a-z0-9_-]{0,63}")
PAYMENT_PATTERN = re.compile(r"emu_[0-9a-f]{32}")
WIRE_PATTERN = re.compile(r"0|[1-9][0-9]{0,35}")


class ProviderUncertain(Exception):
    pass


class ProviderRequestRejected(Exception):
    pass


@dataclass(frozen=True)
class SendTerms:
    account: str
    idempotency_key: str
    amount: str
    currency: str
    version: str
    acceptance_deadline: str


def encode_amount(amount, currency):
    validate_locked_amount(amount)
    if currency not in UNITS:
        raise ValueError("Unsupported emulator currency")
    with localcontext() as context:
        context.prec = 40
        factor = Decimal(10) ** UNITS[currency]
        wire = amount * factor
        if wire != wire.to_integral_value() or wire / factor != amount:
            raise ValueError("Amount cannot be sent exactly")
        return str(int(wire))


def _valid_key(account, key):
    if not isinstance(account, str) or not ACCOUNT_PATTERN.fullmatch(account):
        raise ValueError("Invalid emulator account")
    if not isinstance(key, str) or str(UUID(key)) != key:
        raise ValueError("Invalid idempotency key")


def _deadline(terms):
    _valid_key(terms.account, terms.idempotency_key)
    if terms.currency not in UNITS or terms.version != CONVERSION_VERSION:
        raise ValueError("Invalid terms")
    if not isinstance(terms.amount, str) or not WIRE_PATTERN.fullmatch(terms.amount):
        raise ValueError("Invalid wire amount")
    value = datetime.fromisoformat(terms.acceptance_deadline)
    if value.utcoffset() is None:
        raise ValueError("Missing UTC offset")
    return value


class EmulatorClient:
    def __init__(self, port, timeout):
        if not 1 <= port <= 65535 or timeout <= 0:
            raise ValueError("Invalid emulator endpoint configuration")
        self.port = port
        self.timeout = timeout

    def create_payment(self, terms):
        return self._verified(self._call("/create", asdict(terms)), terms)

    def query_payment(self, terms):
        data = self._call("/query", {"account": terms.account, "idempotency_key": terms.idempotency_key})
        return None if data is None else self._verified(data, terms)

    def _call(self, path, data):
        # No environment-set host, redirects, proxy, or real provider backend.
        try:
            with closing(HTTPConnection("127.0.0.1", self.port, timeout=self.timeout)) as conn:
                conn.request("POST", path, json.dumps(data), {"Content-Type": "application/json"})
                response = conn.getresponse()
                status = response.status
                payload = response.read(8193)
            if len(payload) > 8192:
                raise ProviderUncertain("Oversized response")
            if status == 404 and path == "/query":
                return None
            if status in (409, 410):
                raise ProviderRequestRejected("Provider rejected the request")
            if status != 200:
                raise ProviderUncertain("Provider response unavailable")
            return json.loads(payload)
        except (OSError, HTTPException, ValueError) as error:
            raise ProviderUncertain("Provider response unavailable") from error

    @staticmethod
    def _verified(data, terms):
        if not isinstance(data, dict) or data.get("terms") != asdict(terms) or data.get("status") != "CAPTURED":
            raise ProviderUncertain("Provider evidence does not match the original terms")
        payment_id = data.get("provider_payment_id")
        if not isinstance(payment_id, str) or not PAYMENT_PATTERN.fullmatch(payment_id):
            raise ProviderUncertain("Invalid provider payment identifier")
        if data.get("provider_collection_id") != payment_id:
            raise ProviderUncertain("Invalid provider collection identifier")
        return payment_id


class EmulatorLedger:
    def __init__(self, path, *, clock=None):
        self.path = path
        self.clock = clock or (lambda: datetime.now(UTC))
        with closing(sqlite3.connect(path)) as conn, conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS capture "
                "(account TEXT NOT NULL, uuid TEXT NOT NULL, evidence TEXT NOT NULL, PRIMARY KEY (account, uuid))"
            )

    def create(self, terms):
        deadline = _deadline(terms)
        terms_data = asdict(terms)
        with closing(sqlite3.connect(self.path)) as conn, conn:
            conn.execute("BEGIN IMMEDIATE")
            existing = self._lookup(conn, terms.account, terms.idempotency_key)
            if existing is not None:
                if existing["terms"] != terms_data:
                    return 409, None
                return 200, existing
            if self.clock() >= deadline:
                return 410, None
            payment_id = "emu_" + uuid4().hex
            evidence = {
                "terms": terms_data,
                "status": "CAPTURED",
                "provider_payment_id": payment_id,
                "provider_collection_id": payment_id,
            }
            conn.execute(
                "INSERT INTO capture VALUES (?, ?, ?)",
                (terms.account, terms.idempotency_key, json.dumps(evidence)),
            )
            return 200, evidence

    def query(self, account, idempotency_key):
        _valid_key(account, idempotency_key)
        with closing(sqlite3.connect(self.path)) as conn:
            evidence = self._lookup(conn, account, idempotency_key)
        return (200, evidence) if evidence is not None else (404, None)

    @staticmethod
    def _lookup(conn, account, key):
        row = conn.execute("SELECT evidence FROM capture WHERE account = ? AND uuid = ?", (account, key)).fetchone()
        return json.loads(row[0]) if row else None


def make_emulator_server(port, ledger):
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            self.connection.settimeout(2)
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if not 0 < length <= 4096:
                    return self.send_error(400)
                data = json.loads(self.rfile.read(length))
                if self.path == "/create":
                    status, result = ledger.create(SendTerms(**data))
                elif self.path == "/query":
                    status, result = ledger.query(**data)
                else:
                    status, result = 404, None
            except (TypeError, ValueError):
                return self.send_error(400)
            except sqlite3.Error:
                return self.send_error(503)

            body = json.dumps(result).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            try:
                self.wfile.write(body)
            except OSError:
                pass  # A caller timeout cannot undo the provider's committed capture.

        def log_message(self, format, *args):
            pass

    return ThreadingHTTPServer(("127.0.0.1", port), Handler)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--ledger", required=True)
    args = parser.parse_args()
    with make_emulator_server(args.port, EmulatorLedger(args.ledger)) as server:
        server.serve_forever()
