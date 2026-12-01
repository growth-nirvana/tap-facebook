"""ad_account_activities: its window (history, the runner's days, or the last 30 days), the
request it makes and the stable key of each activity."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from tap_facebook.streams.ad_account_activities import (
    DEFAULT_DAYS,
    HISTORY_DAYS,
    AdAccountActivitiesStream,
    activity_key,
)
from tap_facebook.tap import TapFacebook

NOW = datetime(2026, 12, 1, 15, 0, tzinfo=timezone.utc)


def _stream(**config):
    tap = TapFacebook(config={"access_token": "x", "account_id": "228048715979307", "insight_reports_list": [], **config}, parse_env_config=False)
    return next(s for s in tap.discover_streams() if s.name == "ad_account_activities")


def test_history_reads_everything_meta_keeps():
    since, until = _stream(stream_windows={"ad_account_activities": {"history": True}}).window(NOW)
    assert (since, until) == (NOW - timedelta(days=HISTORY_DAYS), NOW)


def test_runner_window_is_whole_utc_days():
    s = _stream(stream_windows={"ad_account_activities": {"start_date": "2026-11-02", "end_date": "2026-11-30"}})
    since, until = s.window(NOW)
    assert since == datetime(2026, 11, 2, tzinfo=timezone.utc)
    assert until == datetime(2026, 12, 1, tzinfo=timezone.utc)
    # An end of today stops now.
    s = _stream(stream_windows={"ad_account_activities": {"start_date": "2026-11-02", "end_date": "2026-12-01"}})
    assert s.window(NOW)[1] == NOW


def test_without_a_window_the_last_30_days():
    since, until = _stream().window(NOW)
    assert (since, until) == (NOW - timedelta(days=DEFAULT_DAYS), NOW)


def test_request_asks_for_the_fields_and_window():
    s = _stream(stream_windows={"ad_account_activities": {"start_date": "2026-11-02", "end_date": "2026-11-30"}})
    params = s.get_url_params(None, "cursor1")
    assert params["fields"].split(",") == s.columns
    assert params["since"] == int(datetime(2026, 11, 2, tzinfo=timezone.utc).timestamp())
    assert params["after"] == "cursor1"
    assert s.path == "/activities"


def test_key_is_stable_and_distinguishes_activities():
    s = _stream()
    a = s.post_process({"event_type": "update_ad_run_status", "event_time": "2026-11-29T11:16:03+0000", "object_id": 120251659746630171,
                        "extra_data": '{"old_value":"Active"}', "actor_name": "Meta"})
    b = s.post_process({"event_type": "update_ad_run_status", "event_time": "2026-11-29T11:16:03+0000", "object_id": 120251659746630171,
                        "extra_data": '{"old_value":"Paused"}', "actor_name": "Meta"})
    again = s.post_process({"event_type": "update_ad_run_status", "event_time": "2026-11-29T11:16:03+0000", "object_id": "120251659746630171",
                            "extra_data": '{"old_value":"Active"}', "actor_name": "Someone else"})
    assert a["activity_key"] != b["activity_key"]
    assert a["activity_key"] == again["activity_key"] == activity_key(a)
    assert a["account_id"] == "228048715979307" and a["object_id"] == "120251659746630171"
    assert s.primary_keys == ["activity_key"]
    assert set(a) <= set(s.schema["properties"])


def test_extra_data_objects_become_json():
    row = _stream().post_process({"event_type": "x", "extra_data": {"b": 1, "a": 2}})
    assert row["extra_data"] == '{"a": 2, "b": 1}'
