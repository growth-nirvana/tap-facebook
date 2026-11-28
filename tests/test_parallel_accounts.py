"""Insights accounts read several at a time (max_parallel_accounts)."""

from __future__ import annotations

import logging
import threading
import time

import pendulum
import pytest

from tap_facebook.streams.ad_insights import AdsInsightStream

D = pendulum.date


def make_stream(workers: int, accounts: list[str], fail: str | None = None):
    stream = object.__new__(AdsInsightStream)
    stream._report_definition = {
        "level": "ad", "action_breakdowns": [], "action_report_time": "mixed", "breakdowns": [],
        "action_attribution_windows_view": "1d_view", "action_attribution_windows_click": "7d_click",
        "time_increment_days": 1, "days_per_job": 10,
    }
    stream.__dict__["logger"] = logging.getLogger("test.parallel_accounts")
    stream.__dict__["_config"] = {
        "account_ids": ",".join(accounts), "max_parallel_accounts": workers, "end_date": "2026-10-30",
        "start_date": "2026-10-01",
    }
    stream.active = 0
    stream.most = 0
    stream.lock = threading.Lock()
    stream._current_account_id = None
    stream._init_api = lambda: None
    stream._get_start_date = lambda context: D(2026, 10, 1)
    stream._get_selected_columns = lambda: ["spend"]
    stream._load_account = lambda account_id: account_id

    def run(params, account=None):
        with stream.lock:
            stream.active += 1
            stream.most = max(stream.most, stream.active)
        time.sleep(0.02)  # Meta's async job
        with stream.lock:
            stream.active -= 1
        if account == fail:
            raise RuntimeError("(#100) Permissions error")
        return (account, params["time_range"]["since"], params["time_range"]["until"])

    def results(job, since, until):
        account, since, until = job
        day = pendulum.parse(since).date()
        while day <= pendulum.parse(until).date():
            yield {"account_id": account, "date_start": day.to_date_string()}
            day = day.add(days=1)

    stream._run_job_to_completion = run
    stream._iter_job_results_with_retry = results
    return stream


def by_account(rows):
    out: dict[str, list[str]] = {}
    for row in rows:
        out.setdefault(row["account_id"], []).append(row["date_start"])
    return out


ACCOUNTS = [str(100000 + i) for i in range(6)]
DAYS = [f"2026-10-{d:02d}" for d in range(1, 31)]


def test_one_at_a_time_and_parallel_read_the_same_rows():
    one = list(make_stream(1, ACCOUNTS).get_records(None))
    stream = make_stream(4, ACCOUNTS)
    many = list(stream.get_records(None))
    assert len(one) == len(many) == len(ACCOUNTS) * len(DAYS)
    # Every account's every day once, each account's days in order.
    assert by_account(many) == by_account(one) == {a: DAYS for a in ACCOUNTS}
    assert stream.most > 1


def test_one_account_at_a_time_by_default():
    stream = make_stream(0, ACCOUNTS)
    rows = list(stream.get_records(None))
    assert len(rows) == len(ACCOUNTS) * len(DAYS)
    assert stream.most == 1
    assert [r["account_id"] for r in rows] == sorted(r["account_id"] for r in rows)


def test_a_failing_account_stops_the_read_and_is_named():
    stream = make_stream(3, ACCOUNTS, fail=ACCOUNTS[2])
    with pytest.raises(RuntimeError, match=f"Account act_{ACCOUNTS[2]}: RuntimeError: \\(#100\\) Permissions error"):
        list(stream.get_records(None))
