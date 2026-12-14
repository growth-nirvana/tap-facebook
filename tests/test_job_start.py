"""Starting an insights job: a passing error from Meta is retried for up to 10 minutes, then the
tap says what Meta answered (REQUEST FAILED)."""

from __future__ import annotations

import json
import logging

import pytest
from facebook_business.exceptions import FacebookRequestError

from tap_facebook import request_failed
from tap_facebook.streams import ad_insights
from tap_facebook.streams.ad_insights import AdsInsightStream

PARAMS = {"time_range": {"since": "2026-12-01", "until": "2026-12-13"}}


def meta_error(status: int, code: int, message: str, transient: bool) -> FacebookRequestError:
    body = json.dumps({"error": {"code": code, "message": message, "is_transient": transient}})
    return FacebookRequestError("boom", {"method": "POST", "path": "https://graph.facebook.com/v21.0/act_42/insights?access_token=SECRET"}, status, [], body)


class Account:
    def __init__(self, answers):
        self.answers = list(answers)
        self.calls = 0

    def get_id(self):
        return "act_42"

    def get_insights(self, params, is_async):
        self.calls += 1
        answer = self.answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer


@pytest.fixture
def clock(monkeypatch):
    now = {"t": 0.0}
    monkeypatch.setattr(ad_insights.time, "monotonic", lambda: now["t"])
    monkeypatch.setattr(ad_insights.time, "sleep", lambda seconds: now.__setitem__("t", now["t"] + seconds))
    return now


@pytest.fixture
def stream():
    built = object.__new__(AdsInsightStream)
    built.__dict__["logger"] = logging.getLogger("test.job_start")
    built.__dict__["name"] = "adsinsights_default"
    built._retry_wait = lambda attempt, err: 60.0
    return built


def test_a_500_code_2_starting_the_job_is_retried(stream, clock):
    account = Account([meta_error(500, 2, "An unexpected error has occurred.", True), "job"])
    assert stream._start_job(account, PARAMS) == "job"
    assert account.calls == 2 and clock["t"] == 60.0


def test_a_passing_error_that_lasts_is_given_up_after_10_minutes_saying_what_meta_answered(stream, clock, caplog):
    error = meta_error(500, 2, "An unexpected error has occurred. Please retry your request later.", True)
    account = Account([error] * 50)
    with caplog.at_level(logging.ERROR), pytest.raises(FacebookRequestError):
        stream._start_job(account, PARAMS)
    assert clock["t"] <= request_failed.CALL_RETRY_BUDGET_SECONDS
    assert account.calls == 11
    line = next(r.getMessage() for r in caplog.records if request_failed.MARKER in r.getMessage())
    detail = json.loads(line.split(request_failed.MARKER, 1)[1])
    assert detail == {
        "tap": "tap-facebook", "stream": "adsinsights_default", "account_id": "42", "start_date": "2026-12-01",
        "end_date": "2026-12-13", "status": 500, "vendor_code": 2, "transient": True, "cause": "server_error",
        "vendor_message": "An unexpected error has occurred. Please retry your request later.",
        "endpoint": "/act_42/insights", "attempts": 11, "seconds": 600.0,
    }
    assert "SECRET" not in line


def test_an_error_that_will_not_pass_is_not_retried(stream, clock, caplog):
    account = Account([meta_error(400, 100, "Invalid parameter", False)])
    with caplog.at_level(logging.ERROR), pytest.raises(FacebookRequestError) as raised:
        stream._start_job(account, PARAMS)
    assert account.calls == 1 and clock["t"] == 0.0 and raised.value.given_up
    assert any('"attempts": 1' in r.getMessage() for r in caplog.records)


def test_endpoint_drops_the_version_and_query_string():
    assert request_failed.endpoint("https://graph.facebook.com/v21.0/me/adaccounts?access_token=x") == "/me/adaccounts"
    assert request_failed.endpoint(None) is None
