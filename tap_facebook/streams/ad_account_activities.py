"""Stream class for an ad account's activity log (who changed what, when)."""

from __future__ import annotations

import hashlib
import json
import typing as t
from datetime import datetime, time, timedelta, timezone

from singer_sdk.typing import IntegerType, PropertiesList, Property, StringType

from tap_facebook.client import FacebookStream

if t.TYPE_CHECKING:
    from singer_sdk.helpers.types import Context

# How far back a first sync asks: Meta keeps about a year of activities (2026-12-01: December
# 2025 has events, June 2025 none) and answers an older `since` with what it has, newest first,
# so the pages simply end.
HISTORY_DAYS = 3 * 366
# Without a window from the runner: the last 30 days.
DEFAULT_DAYS = 30


def activity_key(record: dict) -> str:
    """A stable id for one activity (Meta gives none): its account, time, type, object and extra data."""
    parts = [str(record.get(k) or "") for k in ("account_id", "event_time", "event_type", "object_id", "extra_data")]
    return hashlib.sha256("\x1f".join(parts).encode()).hexdigest()


class AdAccountActivitiesStream(FacebookStream):
    """https://developers.facebook.com/docs/marketing-api/reference/ad-account/activities/

    One row per activity of each ad account: who (actor, application), when (event_time, UTC;
    date_time_in_timezone, the account's time as Meta words it), what (event_type,
    translated_event_type, the object's type, id and name) and the details (extra_data, JSON:
    old and new values). Activities have no id: activity_key hashes the account, event_time,
    event_type, object_id and extra_data.

    The window is the runner's (config stream_windows.ad_account_activities): {"history": true}
    reads everything Meta keeps, {"start_date", "end_date"} those days (UTC); without one, the
    last 30 days. Pages follow Meta's cursors, newest first.
    """

    name = "ad_account_activities"
    tap_stream_id = "ad_account_activities"
    path = "/activities"
    primary_keys = ["activity_key"]  # noqa: RUF012
    replication_key = None
    page_size = 500

    columns = [  # noqa: RUF012
        "event_type",
        "event_time",
        "actor_id",
        "actor_name",
        "application_id",
        "application_name",
        "object_type",
        "object_id",
        "object_name",
        "translated_event_type",
        "extra_data",
        "date_time_in_timezone",
    ]

    schema = PropertiesList(
        Property("activity_key", StringType),
        Property("account_id", StringType),
        *(Property(c, StringType) for c in columns),
        Property("run_id", IntegerType),
    ).to_dict()

    def window(self, now: datetime | None = None) -> tuple[datetime, datetime]:
        """(since, until) in UTC for this run."""
        now = now or datetime.now(timezone.utc)
        own = dict((self.config.get("stream_windows") or {}).get(self.name) or {})
        if own.get("history"):
            return now - timedelta(days=HISTORY_DAYS), now
        try:
            start = datetime.fromisoformat(str(own["start_date"])[:10]).date() if own.get("start_date") else None
            end = datetime.fromisoformat(str(own["end_date"])[:10]).date() if own.get("end_date") else None
        except ValueError:
            self.logger.warning("%s: stream_windows is not a pair of days; reading the last %d days", self.name, DEFAULT_DAYS)
            start = end = None
        since = datetime.combine(start, time(), timezone.utc) if start else now - timedelta(days=DEFAULT_DAYS)
        until = min(datetime.combine(end + timedelta(days=1), time(), timezone.utc), now) if end else now
        return since, max(until, since)

    def get_url_params(self, context: Context | None, next_page_token: t.Any | None) -> dict[str, t.Any]:  # noqa: ANN401
        params = super().get_url_params(context, next_page_token)
        since, until = self.window()
        params["fields"] = ",".join(self.columns)
        params["since"] = int(since.timestamp())
        params["until"] = int(until.timestamp())
        return params

    def post_process(self, row: dict, context: Context | None = None) -> dict | None:  # noqa: ARG002
        row = {k: row.get(k) for k in self.columns}
        if row.get("extra_data") is not None and not isinstance(row["extra_data"], str):
            row["extra_data"] = json.dumps(row["extra_data"], sort_keys=True)
        for k in ("actor_id", "application_id", "object_id"):
            if row.get(k) is not None:
                row[k] = str(row[k])
        row["account_id"] = str(self.current_account_id)
        row["activity_key"] = activity_key(row)
        return row
