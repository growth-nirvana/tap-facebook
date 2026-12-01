"""Insights job windows read several at a time (max_parallel_jobs) and jobs started ahead."""

from __future__ import annotations

import threading
import time

import pendulum
import pytest

from tap_facebook.streams.ad_insights import JobPrefetcher
from tests.test_parallel_accounts import ACCOUNTS, DAYS, by_account, make_stream


class FakeTap:
    def __init__(self, inflight: int = 12) -> None:
        self.insights_inflight = threading.BoundedSemaphore(inflight)
        self.insights_prefetcher = None


def with_jobs(stream, jobs: int, tap: FakeTap | None = None):
    stream.__dict__["_config"]["max_parallel_jobs"] = jobs
    stream.__dict__["_tap"] = tap or FakeTap()
    stream.__dict__["name"] = "adsinsights_test"
    return stream


def test_windows_of_one_account_read_at_once_give_the_same_rows():
    one = list(make_stream(1, ACCOUNTS[:1]).get_records(None))
    stream = with_jobs(make_stream(1, ACCOUNTS[:1]), 3)
    many = list(stream.get_records(None))
    assert sorted(r["date_start"] for r in many) == [r["date_start"] for r in one] == DAYS
    assert stream.most == 3  # three 10-day windows at once


def test_accounts_and_windows_at_once_are_capped_by_jobs_in_flight():
    stream = with_jobs(make_stream(4, ACCOUNTS), 3, FakeTap(inflight=5))
    rows = list(stream.get_records(None))
    assert {a: sorted(d) for a, d in by_account(rows).items()} == {a: DAYS for a in ACCOUNTS}
    assert 1 < stream.most <= 5


def test_a_failing_window_stops_the_read_and_names_the_account():
    stream = with_jobs(make_stream(3, ACCOUNTS, fail=ACCOUNTS[1]), 2)
    with pytest.raises(RuntimeError, match=f"Account act_{ACCOUNTS[1]}: RuntimeError"):
        list(stream.get_records(None))


def test_jobs_started_ahead_are_used_and_others_run_by_the_reader():
    stream = with_jobs(make_stream(1, ACCOUNTS[:1]), 1)
    started = []

    def ahead(key):
        def run():
            started.append(key)
            time.sleep(0.01)
            return (key[1], key[2], key[3])
        return run

    windows = [("2026-10-01", "2026-10-10"), ("2026-10-11", "2026-10-20"), ("2026-10-21", "2026-10-30")]
    # Only the first two windows are planned ahead; the third is the reader's own.
    plan = [((stream.name, ACCOUNTS[0], s, u), None) for s, u in windows[:2]]
    plan = [(k, ahead(k)) for k, _ in plan]
    prefetcher = JobPrefetcher(2, 4, None)
    stream._tap.insights_prefetcher = prefetcher
    prefetcher.start(plan)
    time.sleep(0.1)
    rows = list(stream.get_records(None))
    prefetcher.close()
    assert [r["date_start"] for r in rows] == DAYS
    assert prefetcher.taken == 2
    assert len(started) == 2


def test_a_reader_never_waits_on_a_job_not_started():
    prefetcher = JobPrefetcher(1, 1, None)
    gate = threading.Event()
    plan = [(("s", "a", "1", "1"), lambda: gate.wait(5) and "first"), (("s", "a", "2", "2"), lambda: "second")]
    prefetcher.start(plan)
    time.sleep(0.05)
    # The second job cannot start (one place, held by the first): the reader runs it itself.
    assert prefetcher.take(("s", "a", "2", "2")) == (False, None)
    gate.set()
    assert prefetcher.take(("s", "a", "1", "1")) == (True, "first")
    prefetcher.close()


def test_forgetting_a_stream_frees_its_places():
    prefetcher = JobPrefetcher(1, 1, None)
    plan = [(("s1", "a", "1", "1"), lambda: "x"), (("s2", "a", "1", "1"), lambda: "y")]
    prefetcher.start(plan)
    time.sleep(0.05)
    prefetcher.forget("s1")  # s1 never took its job
    time.sleep(1.2)
    assert prefetcher.take(("s2", "a", "1", "1")) == (True, "y")
    prefetcher.close()
