"""Meta's rate limits and passing errors: how long to wait, and when to ask for less.

Meta reports how close an app, an ad account and a business are to their limits on every
response, in headers (https://developers.facebook.com/docs/graph-api/overview/rate-limiting):

- ``x-app-usage``: {"call_count", "total_cputime", "total_time"}, each a percentage.
- ``x-ad-account-usage``: {"acc_id_util_pct", "reset_time_duration" (seconds), ...}.
- ``x-business-use-case-usage``: {business id: [{"type", "call_count", "total_cputime",
  "total_time", "estimated_time_to_regain_access" (minutes), ...}]}.
- ``x-fb-ads-insights-throttle``: {"app_id_util_pct", "acc_id_util_pct"}.

A request that hit a limit fails with one of THROTTLE_CODES (4, 17, 32, 341, 613, or the
80000-series business use case limits). Those waits are minutes, not seconds, and Meta says
how many when it knows (estimated_time_to_regain_access). Codes 1 and 2 are passing errors.

Code 1 with HTTP 500 on a list request is usually not passing at all: "Please reduce the
amount of data you're asking for, then retry your request" (sometimes "An unknown error
occurred") fails the same page the same way every time. Only a smaller page clears it
(wants_smaller_page): UAG's account 248608581198974, 2026-11-30, failed 40 tries of the same
adcreatives page at limit 25 across two runs.
"""

from __future__ import annotations

import json
import random
import typing as t

THROTTLE_CODES = frozenset({4, 17, 32, 341, 613, *range(80000, 80015)})
TRANSIENT_CODES = frozenset({1, 2})
# Meta's "temporarily blocked" family is passing too.
TRANSIENT_SUBCODES = frozenset({2446079})

# Usage at or above this percentage: slow down before Meta refuses.
SLOW_DOWN_PCT = 90.0
# Usage at or above this: wait for the window to reset before the next call.
STOP_PCT = 98.0
SLOW_DOWN_SECONDS = 10.0
STOP_SECONDS = 60.0
# Never sleep longer than this in one go (a run's time limit is minded by the runner).
MAX_WAIT_SECONDS = 1800.0

# Waits between tries of a failed request: passing errors from 2 s doubling to 5 minutes; rate
# limits from 1 minute doubling to 15 minutes (or what Meta says, up to MAX_WAIT_SECONDS).
TRANSIENT_BASE, TRANSIENT_MAX = 2.0, 300.0
THROTTLE_BASE, THROTTLE_MAX = 60.0, 900.0

REDUCE_DATA_PHRASES = ("reduce the amount of data", "an unknown error occurred")


def _header(headers: t.Mapping[str, str] | None, name: str) -> t.Any:
    if not headers:
        return None
    raw = headers.get(name)
    if raw is None:
        # requests' headers are case-insensitive; a plain dict may not be.
        raw = next((v for k, v in headers.items() if k.lower() == name), None)
    if not raw:
        return None
    try:
        return json.loads(raw)
    except (TypeError, ValueError):
        return None


def _pct(value: t.Any) -> float:
    try:
        return float(value or 0)
    except (TypeError, ValueError):
        return 0.0


class Usage(t.NamedTuple):
    pct: float  # the highest usage percentage any header reported
    regain_seconds: float  # Meta's estimated wait until access is back (0 when not blocked)
    reset_seconds: float  # the ad account's reset_time_duration
    where: str  # which header and field the highest percentage came from


def usage(headers: t.Mapping[str, str] | None) -> Usage:
    """The highest usage Meta reported on a response, and any wait it named."""
    best, where, regain, reset = 0.0, "", 0.0, 0.0

    def note(value: t.Any, label: str) -> None:
        nonlocal best, where
        pct = _pct(value)
        if pct > best:
            best, where = pct, label

    app = _header(headers, "x-app-usage")
    if isinstance(app, dict):
        for key in ("call_count", "total_cputime", "total_time"):
            note(app.get(key), f"x-app-usage.{key}")
    account = _header(headers, "x-ad-account-usage")
    if isinstance(account, dict):
        note(account.get("acc_id_util_pct"), "x-ad-account-usage.acc_id_util_pct")
        reset = max(reset, _pct(account.get("reset_time_duration")))
    insights = _header(headers, "x-fb-ads-insights-throttle")
    if isinstance(insights, dict):
        for key in ("app_id_util_pct", "acc_id_util_pct"):
            note(insights.get(key), f"x-fb-ads-insights-throttle.{key}")
    buc = _header(headers, "x-business-use-case-usage")
    if isinstance(buc, dict):
        for entries in buc.values():
            for entry in entries if isinstance(entries, list) else [entries]:
                if not isinstance(entry, dict):
                    continue
                kind = entry.get("type") or "?"
                for key in ("call_count", "total_cputime", "total_time"):
                    note(entry.get(key), f"x-business-use-case-usage.{kind}.{key}")
                regain = max(regain, _pct(entry.get("estimated_time_to_regain_access")) * 60)
    return Usage(best, regain, reset, where)


def pause_before_next_call(headers: t.Mapping[str, str] | None) -> tuple[float, str]:
    """Seconds to wait before the next call after a response that succeeded, and why ("" when
    there is no need): Meta's own estimate when it named one, a reset window near the limit, a
    short pause when close to it."""
    u = usage(headers)
    if u.regain_seconds > 0:
        return min(u.regain_seconds, MAX_WAIT_SECONDS), f"Meta asks to wait {u.regain_seconds:.0f} s ({u.where} {u.pct:.0f}%)"
    if u.pct >= STOP_PCT:
        wait = max(u.reset_seconds, STOP_SECONDS)
        return min(wait, MAX_WAIT_SECONDS), f"{u.where} at {u.pct:.0f}%"
    if u.pct >= SLOW_DOWN_PCT:
        return SLOW_DOWN_SECONDS, f"{u.where} at {u.pct:.0f}%"
    return 0.0, ""


def error_of(response: t.Any) -> dict:
    """Meta's error object from a response ({} when it has none)."""
    if response is None:
        return {}
    try:
        body = response.json()
    except Exception:  # noqa: BLE001 - not JSON: no Meta error
        return {}
    error = body.get("error") if isinstance(body, dict) else None
    return error if isinstance(error, dict) else {}


def is_throttle(code: t.Any, subcode: t.Any = None, status: int | None = None) -> bool:
    return code in THROTTLE_CODES or status == 429 or subcode in TRANSIENT_SUBCODES


def wants_smaller_page(status: int | None, code: t.Any, message: str | None) -> bool:
    """Meta's "reduce the amount of data you're asking for": a 500 with code 1 that the same
    page size gets every time."""
    if code != 1 or (status is not None and status < 500):
        return False
    text = (message or "").lower()
    return any(phrase in text for phrase in REDUCE_DATA_PHRASES)


def retry_wait(
    attempt: int,
    *,
    throttled: bool,
    headers: t.Mapping[str, str] | None = None,
    uniform: t.Callable[[float, float], float] = random.uniform,
) -> float:
    """Seconds before try attempt + 2 of a request that failed (attempt counts from 0):
    exponential with up to a quarter more at random; for a rate limit at least what Meta said
    it would take."""
    if throttled:
        wait = min(THROTTLE_BASE * 2**attempt, THROTTLE_MAX)
        wait = max(wait, min(usage(headers).regain_seconds, MAX_WAIT_SECONDS))
    else:
        wait = min(TRANSIENT_BASE * 2**attempt, TRANSIENT_MAX)
    return wait + uniform(0.0, wait / 4)
