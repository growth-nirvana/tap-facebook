"""What the tap says when it gives up on a Meta request, and how long it keeps trying one.

A request that fails for a passing reason (HTTP 5xx, codes 1 and 2, is_transient, a rate limit)
is retried, but never for longer than CALL_RETRY_BUDGET_SECONDS in all: a call that keeps failing
that long fails the run, which the runner retries later as a whole (FourthRev, 2026-12-14:
/me/adaccounts was retried 20 times over 74 minutes, while an insights job that Meta answered
with a 500 was not retried at all).

When it gives up it logs one line, ``REQUEST FAILED {json}`` (aria-singer-taps singer-connector
reads it into the run's error): Meta's HTTP status, error code, subcode, message and is_transient,
the endpoint (its path, without the version or query string), the stream, account and dates, and
how many attempts over how many seconds. Never the token or the query string.
"""

from __future__ import annotations

import json
import re
import typing as t
from urllib.parse import urlparse

MARKER = "REQUEST FAILED "
# The longest one call is retried (all its waits together).
CALL_RETRY_BUDGET_SECONDS = 600
# A path's leading Graph API version ("/v21.0").
_VERSION = re.compile(r"^/v\d+(\.\d+)?(?=/)")
_MESSAGE_MAX = 200


def endpoint(url_or_path: str | None) -> str | None:
    """The path a request went to, without the API version or the query string:
    "/act_123/insights"."""
    if not url_or_path:
        return None
    path = urlparse(str(url_or_path)).path or str(url_or_path)
    path = _VERSION.sub("", path)
    return path if path.startswith("/") else f"/{path}"


def line(
    *,
    stream: str | None,
    status: int | None,
    error: t.Mapping[str, t.Any] | None,
    endpoint_path: str | None,
    attempts: int,
    seconds: float,
    account_id: str | None = None,
    start_date: str | None = None,
    end_date: str | None = None,
) -> str:
    """The REQUEST FAILED line for a request the tap gave up on."""
    error = error or {}
    message = " ".join(str(error.get("message") or "").split())[:_MESSAGE_MAX]
    fields: dict[str, t.Any] = {
        "tap": "tap-facebook",
        "stream": stream,
        "account_id": account_id,
        "start_date": start_date,
        "end_date": end_date,
        "status": status,
        "vendor_code": error.get("code") if isinstance(error.get("code"), int) else None,
        "vendor_subcode": error.get("error_subcode") if isinstance(error.get("error_subcode"), int) else None,
        "vendor_message": message or None,
        "transient": bool(error.get("is_transient")) if "is_transient" in error else None,
        "endpoint": endpoint_path,
        "cause": "server_error" if isinstance(status, int) and status >= 500 else None,
        "attempts": attempts,
        "seconds": round(seconds, 1),
    }
    return MARKER + json.dumps({k: v for k, v in fields.items() if v is not None}, sort_keys=True)
