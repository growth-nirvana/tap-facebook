"""facebook tap class."""

from __future__ import annotations

import threading
import typing as t

from singer_sdk import Tap
from singer_sdk import typing as th  # JSON schema typing helpers

if t.TYPE_CHECKING:
    from tap_facebook.client import FacebookStream

from tap_facebook.streams.ad_insights import JobPrefetcher
from tap_facebook.streams import (
    AdAccountActivitiesStream,
    AdAccountsStream,
    AdCreativeImagesStream,
    AdImages,
    AdLabelsStream,
    AdPreviewsStream,
    AdsetsStream,
    AdsInsightStream,
    AdsStream,
    AdVideos,
    CampaignStream,
    CreativeStream,
    CustomAudiences,
    CustomConversions,
)

STREAM_TYPES = [
    AdsetsStream,
    AdsStream,
    CampaignStream,
    CreativeStream,
    AdLabelsStream,
    AdAccountsStream,
    CustomConversions,
    CustomAudiences,
    AdImages,
    AdVideos,
    AdPreviewsStream,
    AdCreativeImagesStream,
    AdAccountActivitiesStream,
]

DEFAULT_INSIGHT_REPORT = {
    "name": "default",
    "level": "ad",
    "action_breakdowns": [],
    "breakdowns": [],
    "time_increment": "daily",
    "time_increment_days": 1,
    "action_attribution_windows_view": "1d_view",
    "action_attribution_windows_click": "7d_click",
    "action_report_time": "mixed",
    "lookback_window": 28,
}


class TapFacebook(Tap):
    """Singer tap for extracting data from the Facebook Marketing API."""

    name = "tap-facebook"

    def validate_config(self) -> None:
        """Validate the config.

        Raises:
            RuntimeError: If neither account_id nor account_ids is provided
        """
        super().validate_config()
        
        if not self.config.get("account_id") and not self.config.get("account_ids"):
            msg = "Either 'account_id' or 'account_ids' must be provided in the config"
            raise RuntimeError(msg)

    # add parameters you have in config.json
    config_jsonschema = th.PropertiesList(
        th.Property(
            "access_token",
            th.StringType,
            description="The token to authenticate against the API service",
            required=True,
        ),
        th.Property(
            "api_version",
            th.StringType,
            description="The API version to request data from.",
            default="v22.0",
        ),
        th.Property(
            "account_id",
            th.StringType,
            description="Your Facebook Account ID. Required if account_ids is not provided.",
            required=False,
        ),
        th.Property(
            "account_ids",
            th.StringType,
            description="Comma-separated list of Facebook Account IDs to sync. If provided, will override account_id.",
            required=False,
        ),
        th.Property(
            "insight_reports_list",
            th.ArrayType(
                th.ObjectType(
                    th.Property(
                        "name",
                        th.StringType,
                        description=(
                            "A name used to define your custom report. "
                            "This will included in the stream name. "
                            "Changing this name will affect incremental bookmark values."
                        ),
                        required=True,
                    ),
                    th.Property(
                        "level",
                        th.StringType,
                        description="Represents the level of result aggregation.",
                        default="ad",
                    ),
                    th.Property(
                        "action_breakdowns",
                        th.ArrayType(th.StringType),
                        description=(
                            "How to break down action results. Supports more than one breakdowns."
                        ),
                        default=[],
                    ),
                    th.Property(
                        "breakdowns",
                        th.ArrayType(th.StringType),
                        description=(
                            "How to break down the result. "
                            "For more than one breakdown, only certain combinations are available: "
                            "See 'Combining Breakdowns' in the "
                            "[Breakdowns page](https://developers.facebook.com/docs/marketing-api/insights/breakdowns). "  # noqa: E501
                            "The option impression_device cannot be used by itself"
                        ),
                        default=[],
                    ),
                    th.Property(
                        "time_increment",
                        th.StringType,
                        description=(
                            "The time increment for aggregating stats. Use 'monthly' for monthly aggregation "
                            "or 'daily' (default) to use time_increment_days."
                        ),
                        default="daily",
                    ),
                    th.Property(
                        "time_increment_days",
                        th.IntegerType,
                        description=(
                            "The amount of days to aggregate your stats by, in days. "
                            "A value of 1 will return a daily aggregation of your stats."
                        ),
                        default=1,
                    ),
                    th.Property(
                        "days_per_job",
                        th.IntegerType,
                        description=(
                            "How many days one insights job covers (a multiple of "
                            "time_increment_days; default: time_increment_days). Rows are still "
                            "one per increment; larger values mean far fewer jobs. A job Meta "
                            "finds too large is split in two."
                        ),
                    ),
                    th.Property(
                        "action_attribution_windows_view",
                        th.StringType,
                        description=(
                            "The attribution window for the actions. For example, "
                            "28d_view means the API returns all actions that happened "
                            "28 days after someone viewed the ad."
                        ),
                        default="1d_view",
                    ),
                    th.Property(
                        "action_attribution_windows_click",
                        th.StringType,
                        description=(
                            "The attribution window for the actions. "
                            "For example, 28d_click means the API returns "
                            "all actions that happened 28 days after someone clicked on the ad."
                        ),
                        default="7d_click",
                    ),
                    th.Property(
                        "action_report_time",
                        th.StringType,
                        description=(
                            "Determines the report time of action stats. "
                            "For example, if a person saw the ad on Jan 1st but converted on Jan "
                            "2nd, when you query the API with action_report_time=impression, you "
                            "see a conversion on Jan 1st. When you query the API with "
                            "action_report_time=conversion, you see a conversion on Jan 2nd."
                        ),
                        default="mixed",
                    ),
                    th.Property(
                        "lookback_window",
                        th.IntegerType,
                        description=(
                            "Facebook freezes insight data 28 days after it was generated, which "
                            "means that all data from the past 28 days may have changed since we "
                            "last emitted it, so we attempt to retrieve it again."
                        ),
                        default=28,
                    ),
                ),
            ),
            description=(
                "A list of insight report definitions. See the "
                "[Ad Insights docs](https://developers.facebook.com/docs/marketing-api/reference/adgroup/insights) "  # noqa: E501
                "for more details."
            ),
            default=[],
        ),
        th.Property(
            "ad_preview_formats",
            th.ArrayType(th.StringType),
            description=(
                "Ad formats to request from the Meta /{ad-id}/previews endpoint "
                "for the ad_previews stream. Each ad will be queried once per "
                "format and yield one row per (ad_id, ad_format). Examples: "
                "INSTAGRAM_STANDARD, INSTAGRAM_STORY, FACEBOOK_STORY, "
                "MOBILE_FEED_STANDARD, DESKTOP_FEED_STANDARD."
            ),
            required=False,
        ),
        th.Property(
            "ad_preview_concurrency",
            th.IntegerType,
            description=(
                "ad_previews: preview requests in flight at once (each ad is one request per "
                "format). Default 8; 1 reads one at a time."
            ),
            required=False,
        ),
        th.Property(
            "days_per_job",
            th.IntegerType,
            description=(
                "Default days per insights job for every report without its own "
                "days_per_job, including the built-in adsinsights_default. Rows are still "
                "one per time increment. Unset: one job per increment."
            ),
            required=False,
        ),
        th.Property(
            "max_parallel_accounts",
            th.IntegerType,
            description=(
                "Ad accounts read at a time by the insights streams (each account's own "
                "jobs stay in order). Unset or 1: one account after another."
            ),
            required=False,
        ),
        th.Property(
            "max_parallel_jobs",
            th.IntegerType,
            description=(
                "Insights jobs of one ad account read at a time (its job windows). Unset or 1: "
                "one window after another, in order."
            ),
            required=False,
        ),
        th.Property(
            "max_jobs_in_flight",
            th.IntegerType,
            description=(
                "Insights jobs read at a time over all ad accounts of a report, when "
                "max_parallel_jobs is above 1. Default 12."
            ),
            required=False,
        ),
        th.Property(
            "insights_jobs_ahead",
            th.IntegerType,
            description=(
                "Insights jobs of the reports still to come started ahead, so Meta's waits "
                "overlap the reading of earlier ones (at most twice this many started and not "
                "yet read). Unset or 0: none."
            ),
            required=False,
        ),
        th.Property(
            "stream_windows",
            th.ObjectType(additional_properties=th.ObjectType(
                th.Property("start_date", th.DateType),
                th.Property("end_date", th.DateType),
                th.Property("history", th.BooleanType),
            )),
            description=(
                "Per stream, its own window instead of start_date / end_date, set by the runner from the "
                "stream's sync policy: {start_date, end_date}, or {history: true} for everything Meta keeps "
                "(ad_account_activities)."
            ),
            required=False,
        ),
        th.Property(
            "start_date",
            th.DateTimeType,
            description="The earliest record date to sync",
        ),
        th.Property(
            "end_date",
            th.DateTimeType,
            description="The latest record date to sync",
        ),
    ).to_dict()

    def sync_all(self) -> None:
        """Every stream, as the SDK syncs them, with the insights jobs of the reports to come
        started ahead (insights_jobs_ahead) and a cap on insights jobs read at once."""
        self.insights_inflight = threading.BoundedSemaphore(int(self.config.get("max_jobs_in_flight") or 12))
        self.insights_prefetcher = None
        ahead = int(self.config.get("insights_jobs_ahead") or 0)
        if ahead > 0:
            stop = threading.Event()
            plan = []
            for stream in self.streams.values():
                if isinstance(stream, AdsInsightStream) and stream.selected:
                    if not plan:
                        stream._init_api()  # noqa: SLF001
                    try:
                        plan.extend(stream.prefetch_plan(stop))
                    except Exception as exc:  # noqa: BLE001 - the stream then runs its own jobs
                        self.logger.warning("Not starting %s's insights jobs ahead: %s", stream.name, exc)
            if plan:
                prefetcher = JobPrefetcher(ahead, ahead * 2, self.logger)
                prefetcher.stop = stop
                self.logger.info("Starting up to %s of %s insights jobs ahead", ahead, len(plan))
                prefetcher.start(plan)
                self.insights_prefetcher = prefetcher
        try:
            super().sync_all()
        finally:
            if self.insights_prefetcher is not None:
                self.logger.info("Insights jobs started ahead and used: %s", self.insights_prefetcher.taken)
                self.insights_prefetcher.close()

    def discover_streams(self) -> list[FacebookStream | AdsInsightStream]:
        """Return a list of discovered streams.

        Returns:
            A list of discovered streams.
        """
        streams = [stream_class(tap=self) for stream_class in STREAM_TYPES]
        report_configs = [  # type: ignore[misc]
            DEFAULT_INSIGHT_REPORT,
            *self.config.get("insight_reports_list"),
        ]
        insight_streams = [
            AdsInsightStream(
                tap=self,
                report_definition=insight_report_definition,
            )
            for insight_report_definition in report_configs
        ]
        return [*streams, *insight_streams]


if __name__ == "__main__":
    TapFacebook.cli()
