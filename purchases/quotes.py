import http.client
import json
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal, DecimalException, ROUND_HALF_UP, localcontext
from urllib.request import Request, urlopen

from django.conf import settings
from django.utils import timezone

# ISO 4217 minor units for the currencies offered by this checkout.
CURRENCY_PLACES = {
    "AUD": 2, "CAD": 2, "CHF": 2, "CNY": 2, "EUR": 2, "GBP": 2, "HKD": 2,
    "JPY": 0, "KRW": 0, "KWD": 3, "SGD": 2, "USD": 2,
}
QUOTE_TTL = timedelta(minutes=5)
MAX_RATE_AGE = timedelta(hours=2)
RATE_QUANTUM = Decimal("0.000000000001")
ROUNDING_MODE = "ROUND_HALF_UP"
LATEST_RATES_URL = "https://openexchangerates.org/api/latest.json"


class QuoteUnavailable(Exception):
    pass


@dataclass(frozen=True)
class Rate:
    value: Decimal
    source: str
    observed_at: datetime
    expires_at: datetime | None


def _positive_rate(value):
    if type(value) not in (int, Decimal):
        raise ValueError("Invalid exchange rate")
    rate = Decimal(value)
    if not rate.is_finite() or rate <= 0:
        raise ValueError("Invalid exchange rate")
    return rate


def get_rate(original_currency, target_currency):
    if original_currency == target_currency:
        now = timezone.now()
        return Rate(Decimal(1), "SAME_CURRENCY", now, None)

    app_id = settings.OPEN_EXCHANGE_RATES_APP_ID
    if not app_id:
        raise QuoteUnavailable
    request = Request(LATEST_RATES_URL, headers={"Accept": "application/json"})
    request.add_unredirected_header("Authorization", f"Token {app_id}")
    try:
        with urlopen(request, timeout=2) as response:
            payload = json.loads(response.read(262_144), parse_float=Decimal)
        if payload["base"] != "USD" or type(payload["timestamp"]) is not int:
            raise ValueError("Invalid rate response")
        observed_at = datetime.fromtimestamp(payload["timestamp"], tz=UTC)
        expires_at = observed_at + MAX_RATE_AGE
        if not observed_at <= timezone.now() < expires_at:
            raise ValueError("Rate timestamp is outside the freshness window")

        rates = payload["rates"]
        base = Decimal(1) if original_currency == "USD" else _positive_rate(rates[original_currency])
        target = Decimal(1) if target_currency == "USD" else _positive_rate(rates[target_currency])
        with localcontext() as context:
            context.prec = 48
            value = (target / base).quantize(RATE_QUANTUM, rounding=ROUND_HALF_UP)
        if not 0 < value < Decimal("1e12"):
            raise ValueError("Rate is outside stored precision")
    except (OSError, http.client.HTTPException, DecimalException, KeyError, TypeError, ValueError, OverflowError):
        raise QuoteUnavailable from None
    return Rate(value, "OPEN_EXCHANGE_RATES", observed_at, expires_at)


def validate_locked_amount(value):
    if not isinstance(value, Decimal) or not value.is_finite() or not 0 <= value < Decimal("1e33"):
        raise ValueError("Amount must be a finite, nonnegative Decimal with at most 33 integer digits")
    with localcontext() as context:
        context.prec = 36
        try:
            exact = value == value.quantize(Decimal("0.001"))
        except DecimalException:
            exact = False
        if not exact:
            raise ValueError("Amount must be exactly representable with three decimal places")
    return value


def quote_values(*, unit_price, quantity, original_currency, target_currency, rate, now, reservation_deadline):
    expires_at = min(now + QUOTE_TTL, rate.expires_at or reservation_deadline, reservation_deadline)
    if expires_at <= now or now < rate.observed_at:
        raise QuoteUnavailable
    original_quantum = Decimal(1).scaleb(-CURRENCY_PLACES[original_currency])
    if unit_price != unit_price.quantize(original_quantum):
        raise QuoteUnavailable

    places = CURRENCY_PLACES[target_currency]
    with localcontext() as context:
        context.prec = 48
        amount = (unit_price * quantity * rate.value).quantize(Decimal(1).scaleb(-places), rounding=ROUND_HALF_UP)
    return {
        "exchange_rate": rate.value, "rate_source": rate.source, "rate_at": rate.observed_at,
        "quoted_at": now, "quote_expires_at": expires_at, "rounding_mode": ROUNDING_MODE,
        "currency_places": places, "final_amount": amount,
    }
