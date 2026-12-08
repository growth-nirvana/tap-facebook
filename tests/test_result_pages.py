"""Insights results read page by page: a failed or unreadable page is fetched again from the same cursor."""

from __future__ import annotations

import logging

import pytest
from facebook_business.exceptions import FacebookRequestError

from tap_facebook.streams import ad_insights
from tap_facebook.streams.ad_insights import AdsInsightStream, BadResultPage, bad_result_page, describe_body


class FakeResponse:
    def __init__(self, body):
        self.body = body

    def json(self):
        return self.body


class FakeApi:
    """Serves the planned answers for each `after` cursor in order."""

    def __init__(self, plan):
        self.plan = {key: list(answers) for key, answers in plan.items()}
        self.calls = []

    def call(self, method, path, params=None):
        after = params.get("after")
        self.calls.append(after)
        answer = self.plan[after].pop(0)
        if isinstance(answer, Exception):
            raise answer
        return FakeResponse(answer)


class FakeJob:
    def __init__(self, api):
        self.api = api

    def get_api_assured(self):
        return self.api

    def get_id_assured(self):
        return "123"


def page(rows, after=None):
    body = {"data": rows}
    if after:
        body["paging"] = {"cursors": {"after": after}, "next": f"https://graph.facebook.com/v21.0/123/insights?access_token=SECRET&after={after}"}
    return body


@pytest.fixture
def stream(monkeypatch):
    monkeypatch.setattr(ad_insights.time, "sleep", lambda _seconds: None)
    built = object.__new__(AdsInsightStream)
    built.__dict__["logger"] = logging.getLogger("test.result_pages")
    built._retry_wait = lambda attempt, err: 0
    return built


def rows(stream, api):
    return list(stream._iter_job_results_with_retry(FakeJob(api), "2026-01-01", "2026-01-01"))


def test_reads_every_page_in_order(stream):
    api = FakeApi({None: [page([{"ad_id": "1"}], after="A")], "A": [page([{"ad_id": "2"}])]})
    assert rows(stream, api) == [{"ad_id": "1"}, {"ad_id": "2"}]


def test_a_bad_page_is_fetched_again_from_the_same_cursor_without_repeating_rows(stream, caplog):
    api = FakeApi({
        None: [page([{"ad_id": "1"}], after="A")],
        "A": [{"data": "oops", "paging": {"next": "https://x?access_token=SECRET"}}, page([{"ad_id": "2"}])],
    })
    with caplog.at_level(logging.WARNING):
        assert rows(stream, api) == [{"ad_id": "1"}, {"ad_id": "2"}]
    assert api.calls == [None, "A", "A"]
    assert "data is str, not a list" in caplog.text
    assert "SECRET" not in caplog.text


def test_a_transient_error_retries_only_that_page(stream):
    error = FacebookRequestError("boom", {}, 500, [], '{"error": {"code": 2, "is_transient": true, "message": "x"}}')
    api = FakeApi({None: [page([{"ad_id": "1"}], after="A")], "A": [error, page([{"ad_id": "2"}])]})
    assert rows(stream, api) == [{"ad_id": "1"}, {"ad_id": "2"}]
    assert api.calls == [None, "A", "A"]


def test_a_page_that_stays_bad_fails_with_what_meta_sent(stream):
    api = FakeApi({None: [["not", "an", "object"]] * ad_insights.INSIGHTS_RESULT_MAX_RETRIES})
    with pytest.raises(BadResultPage, match="body is list"):
        rows(stream, api)


def test_bad_result_page_names_the_problem():
    assert bad_result_page({"data": []}) is None
    assert bad_result_page({"data": [{"a": 1}]}) is None
    assert bad_result_page({"data": None}) == "data is NoneType, not a list"
    assert bad_result_page({"data": [{"a": 1}, "x"]}) == "row 1 is str, not an object"
    assert bad_result_page(True) == "body is bool, not an object"


def test_describe_body_never_logs_the_token():
    text = describe_body({"data": "x", "error_url": "https://a?access_token=SECRET&b=1", "paging": {"next": "n", "cursors": {"after": "A"}}})
    assert "SECRET" not in text and "access_token=REDACTED" in text and "cursors" in text
