"""Meta's rate limits and "reduce the amount of data" errors: wait, ask for less, carry on."""

from __future__ import annotations

import json
from urllib.parse import parse_qs, urlparse

import pytest
import requests

from tap_facebook import throttle
from tap_facebook.streams.creative import CreativeStream
from tap_facebook.tap import TapFacebook

REDUCE = "Please reduce the amount of data you're asking for, then retry your request"


def _response(url: str, status: int, body: dict, headers: dict | None = None) -> requests.Response:
    response = requests.Response()
    response.status_code = status
    response._content = json.dumps(body).encode()
    response.url = url
    response.headers.update(headers or {})
    response.reason = "x"
    return response


def test_usage_reads_every_header_and_meta_s_own_wait() -> None:
    headers = {
        "x-app-usage": json.dumps({"call_count": 12, "total_cputime": 5, "total_time": 7}),
        "x-ad-account-usage": json.dumps({"acc_id_util_pct": 40, "reset_time_duration": 120}),
        "x-business-use-case-usage": json.dumps(
            {"123": [{"type": "ads_management", "call_count": 99, "total_cputime": 3, "total_time": 4, "estimated_time_to_regain_access": 2}]}
        ),
    }
    u = throttle.usage(headers)
    assert (u.pct, u.regain_seconds, u.reset_seconds) == (99, 120, 120)
    assert u.where == "x-business-use-case-usage.ads_management.call_count"
    assert throttle.pause_before_next_call(headers)[0] == 120  # Meta's estimate wins
    assert throttle.pause_before_next_call({"x-app-usage": json.dumps({"call_count": 92})})[0] == throttle.SLOW_DOWN_SECONDS
    near = {"x-ad-account-usage": json.dumps({"acc_id_util_pct": 99, "reset_time_duration": 300})}
    assert throttle.pause_before_next_call(near)[0] == 300
    assert throttle.pause_before_next_call({"x-app-usage": "not json"}) == (0.0, "")
    assert throttle.pause_before_next_call(None) == (0.0, "")


def test_which_errors_want_a_smaller_page_or_a_long_wait() -> None:
    assert throttle.wants_smaller_page(500, 1, REDUCE)
    assert throttle.wants_smaller_page(500, 1, "An unknown error occurred")
    assert not throttle.wants_smaller_page(500, 2, REDUCE)
    assert not throttle.wants_smaller_page(400, 1, REDUCE)
    assert all(throttle.is_throttle(code) for code in (4, 17, 32, 613, 80000, 80004, 80014))
    assert throttle.is_throttle(None, status=429) and not throttle.is_throttle(1, status=500)


def test_retry_waits_grow_with_jitter_and_rate_limits_wait_minutes() -> None:
    low = lambda a, _b: a  # noqa: E731 - no jitter
    assert [throttle.retry_wait(n, throttled=False, uniform=low) for n in range(10)] == [2, 4, 8, 16, 32, 64, 128, 256, 300, 300]
    assert [throttle.retry_wait(n, throttled=True, uniform=low) for n in range(6)] == [60, 120, 240, 480, 900, 900]
    told = {"x-business-use-case-usage": json.dumps({"1": [{"type": "ads_insights", "estimated_time_to_regain_access": 20}]})}
    assert throttle.retry_wait(0, throttled=True, headers=told, uniform=low) == 1200
    high = lambda _a, b: b  # noqa: E731 - the most jitter
    assert throttle.retry_wait(0, throttled=True, uniform=high) == 75


class FakeMeta:
    """Plays Meta's adcreatives edge: account 248608581198974 answers "reduce the amount of data"
    to pages bigger than 6 rows (as on 2026-11-30); account 1 is rate limited once (code 17,
    Meta asks for a minute) and has one passing 5xx; every account has 15 creatives."""

    TOTAL = 15

    def __init__(self) -> None:
        self.calls: list[tuple[str, int]] = []
        self.throttled = False
        self.passing = False

    def send(self, request, **_kwargs) -> requests.Response:
        url = urlparse(request.url)
        query = {k: v[0] for k, v in parse_qs(url.query).items()}
        account = url.path.split("/")[2].removeprefix("act_")
        limit = int(query["limit"])
        self.calls.append((account, limit))
        if account == "1" and not self.throttled:
            self.throttled = True
            usage = {"1": [{"type": "ads_management", "call_count": 100, "estimated_time_to_regain_access": 1}]}
            body = {"error": {"code": 17, "message": "User request limit reached"}}
            return _response(request.url, 400, body, {"x-business-use-case-usage": json.dumps(usage)})
        if account == "1" and not self.passing:
            self.passing = True
            return _response(request.url, 503, {"error": {"code": 2, "message": "Service temporarily unavailable", "is_transient": True}})
        if account == "248608581198974" and limit > 6:
            return _response(request.url, 500, {"error": {"code": 1, "message": REDUCE, "type": "OAuthException"}})
        start = int(query.get("after", 0))
        rows = [{"id": f"{account}-{i}", "account_id": account, "name": f"c{i}"} for i in range(start, min(start + limit, self.TOTAL))]
        end = start + len(rows)
        paging = {"cursors": {"after": str(end)}} if end < self.TOTAL else {}
        return _response(request.url, 200, {"data": rows, "paging": paging}, {"x-app-usage": json.dumps({"call_count": 5})})


@pytest.fixture
def sleeps(monkeypatch) -> list[float]:
    slept: list[float] = []
    monkeypatch.setattr("backoff._sync.time.sleep", slept.append)
    monkeypatch.setattr("tap_facebook.client.time.sleep", slept.append)
    return slept


def _creatives(accounts: str) -> CreativeStream:
    config = {"start_date": "2026-01-01T00:00:00Z", "access_token": "x", "account_id": "1", "account_ids": accounts}
    tap = TapFacebook(config=config, parse_env_config=False)
    return next(s for s in tap.streams.values() if isinstance(s, CreativeStream))


def test_creatives_ask_for_less_until_meta_answers_and_ride_out_limits(monkeypatch, sleeps) -> None:
    # aria_88 run 74ed3145 (2026-11-30): the same limit=25 page of account 248608581198974 failed
    # 20 tries over an hour, twice, and ended the run. Now the page halves until Meta answers,
    # without spending tries or waiting, and the rest of the account keeps the smaller page.
    meta = FakeMeta()
    stream = _creatives("1,248608581198974,3")
    monkeypatch.setattr(stream.requests_session, "send", meta.send)
    rows = list(stream.get_records(None))

    by_account: dict[str, list[str]] = {}
    for row in rows:
        by_account.setdefault(row["account_id"], []).append(row["id"])
    assert {a: len(ids) for a, ids in by_account.items()} == {"1": 15, "248608581198974": 15, "3": 15}
    assert len({r["id"] for r in rows}) == 45  # no row twice, none lost

    big = [limit for account, limit in meta.calls if account == "248608581198974"]
    assert big[:3] == [25, 12, 6]  # halved twice, then answered
    assert set(big[3:]) == {6}  # 15 rows: done in three pages of 6, before it grows again
    assert {limit for account, limit in meta.calls if account == "3"} == {25}  # the next account starts full again

    # Two waits, both for account 1: the rate limit waited Meta's minute or more, the 5xx seconds.
    assert len(sleeps) == 2
    assert 60 <= sleeps[0] <= 60 * 1.25 + 1
    assert sleeps[1] < 10


def test_a_page_of_one_that_is_still_too_much_is_retried_then_fails(monkeypatch, sleeps) -> None:
    class Never(FakeMeta):
        def send(self, request, **kwargs):
            self.calls.append(("x", 0))
            return _response(request.url, 500, {"error": {"code": 1, "message": REDUCE}})

    meta = Never()
    stream = _creatives("9")
    monkeypatch.setattr(stream.requests_session, "send", meta.send)
    monkeypatch.setattr(type(stream), "backoff_max_tries", lambda self: 3)
    from singer_sdk.exceptions import RetriableAPIError

    with pytest.raises(RetriableAPIError, match="reduce the amount of data"):
        list(stream.get_records(None))
    # 25, 12, 6, 3, 1, then two more tries of the one-row page.
    assert len(meta.calls) == 5 + 2


def test_a_reduced_page_grows_back_once_meta_answers_again(monkeypatch, sleeps) -> None:
    # aria_88 (2026-12-01): one heavy stretch of creatives took account 248608581198974 to a page
    # of one row for the rest of the account; 3 h runs, four in a row, never finished. Now the
    # page doubles back after PAGE_GROW_AFTER answered pages.
    class HeavyStart(FakeMeta):
        TOTAL = 300

        def send(self, request, **kwargs):
            url = urlparse(request.url)
            query = {k: v[0] for k, v in parse_qs(url.query).items()}
            limit, start = int(query["limit"]), int(query.get("after", 0))
            self.calls.append(("a", limit))
            if start < 4 and limit > 1:  # the first rows are too much at any page above one
                return _response(request.url, 500, {"error": {"code": 1, "message": REDUCE}})
            rows = [{"id": f"a-{i}", "account_id": "a", "name": f"c{i}"} for i in range(start, min(start + limit, self.TOTAL))]
            end = start + len(rows)
            paging = {"cursors": {"after": str(end)}} if end < self.TOTAL else {}
            return _response(request.url, 200, {"data": rows, "paging": paging})

    meta = HeavyStart()
    stream = _creatives("5")
    monkeypatch.setattr(stream.requests_session, "send", meta.send)
    rows = list(stream.get_records(None))
    assert len({r["id"] for r in rows}) == 300 and len(rows) == 300  # none lost, none twice
    limits = [limit for _, limit in meta.calls]
    assert limits[:5] == [25, 12, 6, 3, 1]
    assert limits[-1] == 25  # back to full pages
    assert len(limits) < 40  # not ~300 one-row pages
