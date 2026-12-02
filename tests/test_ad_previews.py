"""ad_previews: previews fetched ad_preview_concurrency at a time, rows in the same order,
rate limits waited out with Meta's waits."""

from __future__ import annotations

import json
import threading
import time

import requests

from tap_facebook.streams.ad_previews import AdPreviewsStream
from tap_facebook.tap import TapFacebook


def _response(url: str, status: int, body: dict, headers: dict | None = None) -> requests.Response:
    response = requests.Response()
    response.status_code = status
    response._content = json.dumps(body).encode()
    response.url = url
    response.headers.update(headers or {})
    response.reason = "x"
    return response


class FakeMeta:
    """Two accounts of 250 and 3 ads (pages of 200); each preview takes 20 ms."""

    ADS = {"1": 250, "2": 3}

    def __init__(self, throttle_once: bool = False) -> None:
        self.lock = threading.Lock()
        self.in_flight = 0
        self.peak = 0
        self.preview_calls = 0
        self.throttle_once = throttle_once

    def get(self, url, headers=None, params=None, timeout=None):
        params = params or {}
        if "/ads" in url:
            account = url.split("act_")[1].split("/")[0]
            start = int(params.get("after", 0))
            total = self.ADS[account]
            ids = [{"id": f"{account}-{i}", "name": f"ad {i}", "effective_status": "ACTIVE"} for i in range(start, min(start + 200, total))]
            end = start + len(ids)
            paging = {"cursors": {"after": str(end)}} if end < total else {}
            return _response(url, 200, {"data": ids, "paging": paging})
        with self.lock:
            self.in_flight += 1
            self.peak = max(self.peak, self.in_flight)
            self.preview_calls += 1
            first = self.preview_calls == 1
        try:
            time.sleep(0.02)
            if self.throttle_once and first:
                return _response(url, 400, {"error": {"code": 17, "message": "User request limit reached"}})
            ad_id = url.rsplit("/", 2)[-2]
            body = f'<iframe src="https://fb.example/p?ad={ad_id}&amp;f={params["ad_format"]}"></iframe>'
            return _response(url, 200, {"data": [{"body": body}]})
        finally:
            with self.lock:
                self.in_flight -= 1


def _stream(meta: FakeMeta, monkeypatch, **config) -> AdPreviewsStream:
    tap = TapFacebook(
        config={"access_token": "x", "account_id": "1", "account_ids": "1,2", "start_date": "2026-01-01T00:00:00Z", **config},
        parse_env_config=False,
    )
    stream = next(s for s in tap.streams.values() if isinstance(s, AdPreviewsStream))
    session = requests.Session()
    monkeypatch.setattr(session, "get", meta.get)
    stream.__dict__["_http"] = session
    return stream


def test_previews_run_eight_at_a_time_in_the_same_order(monkeypatch) -> None:
    meta = FakeMeta()
    started = time.monotonic()
    rows = list(_stream(meta, monkeypatch).get_records(None))
    took = time.monotonic() - started
    assert len(rows) == (250 + 3) * 5  # every ad, every format
    assert len({(r["ad_id"], r["ad_format"]) for r in rows}) == len(rows)
    # Same order as one at a time: account, then ad, then format.
    assert [r["ad_id"] for r in rows[:6]] == ["1-0"] * 5 + ["1-1"]
    assert rows[-1]["ad_id"] == "2-2" and rows[-1]["account_id"] == "2"
    assert rows[0]["preview_url"] == "https://fb.example/p?ad=1-0&f=INSTAGRAM_STANDARD"
    assert meta.peak == 8
    assert took < 1265 * 0.02 / 4  # one at a time would take ~25 s


def test_concurrency_setting(monkeypatch) -> None:
    meta = FakeMeta()
    rows = list(_stream(meta, monkeypatch, ad_preview_concurrency=3, ad_preview_formats=["MOBILE_FEED_STANDARD"]).get_records(None))
    assert len(rows) == 253
    assert meta.peak == 3


def test_a_rate_limit_waits_meta_s_minutes_then_goes_on(monkeypatch) -> None:
    slept: list[float] = []
    monkeypatch.setattr("tap_facebook.streams.ad_previews.time.sleep", lambda s: slept.append(s))
    meta = FakeMeta(throttle_once=True)
    monkeypatch.setattr(FakeMeta, "ADS", {"1": 2, "2": 0})
    rows = list(_stream(meta, monkeypatch, ad_preview_concurrency=1).get_records(None))
    assert len(rows) == 2 * 5  # the throttled preview was retried, nothing lost
    assert max(slept) >= 60  # a rate limit waits a minute or more, not 2 s
