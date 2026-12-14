"""Stream class for AdInsights."""

from __future__ import annotations

import queue
import re
import threading
import time
import typing as t
from concurrent.futures import ThreadPoolExecutor
from functools import lru_cache

import facebook_business.adobjects.user as fb_user
import pendulum
import json
import requests
from facebook_business.adobjects.adaccount import AdAccount
from facebook_business.adobjects.adreportrun import AdReportRun
from facebook_business.adobjects.adsactionstats import AdsActionStats
from facebook_business.adobjects.adshistogramstats import AdsHistogramStats
from facebook_business.adobjects.adsinsights import AdsInsights
from facebook_business.exceptions import FacebookRequestError
from facebook_business.api import FacebookAdsApi

from singer_sdk import typing as th

from singer_sdk.streams.core import REPLICATION_INCREMENTAL, Stream

from tap_facebook import request_failed, throttle

if t.TYPE_CHECKING:
    from singer_sdk.helpers.types import Context

EXCLUDED_FIELDS = [
    "total_postbacks",
    "adset_end",
    "adset_start",
    "conversion_lead_rate",
    "cost_per_conversion_lead",
    "cost_per_dda_countby_convs",
    "cost_per_one_thousand_ad_impression",
    "cost_per_unique_conversion",
    "creative_media_type",
    "dda_countby_convs",
    "dda_results",
    "instagram_upcoming_event_reminders_set",
    "interactive_component_tap",
    "marketing_messages_cost_per_delivered",
    "marketing_messages_cost_per_link_btn_click",
    "marketing_messages_spend",
    "place_page_name",
    "total_postbacks",
    "total_postbacks_detailed",
    "total_postbacks_detailed_v4",
    "unique_conversions",
    "unique_video_continuous_2_sec_watched_actions",
    "unique_video_view_15_sec",
    "__module__",
    "__doc__",
    "__dict__",
    "__firstlineno__",  # Python 3.13+
    "__static_attributes__",  # Python 3.13+
    # No longer available >= v19.0: https://developers.facebook.com/docs/marketing-api/marketing-api-changelog/version19.0/
    "age_targeting",
    "gender_targeting",
    "labels",
    "location",
    "estimated_ad_recall_rate_lower_bound",
    "estimated_ad_recall_rate_upper_bound",
    "estimated_ad_recallers_lower_bound",
    "estimated_ad_recallers_upper_bound",
]

SLEEP_TIME_INCREMENT = 5
INSIGHTS_MAX_WAIT_TO_START_SECONDS = 5 * 60
INSIGHTS_MAX_WAIT_TO_FINISH_SECONDS = 30 * 60
INSIGHTS_RESULT_MAX_RETRIES = 8
INSIGHTS_RETRYABLE_CODES = {368, *throttle.TRANSIENT_CODES, *throttle.THROTTLE_CODES}
# Meta's "please reduce the amount of data you're asking for" (code 100).
INSIGHTS_TOO_MUCH_DATA_SUBCODE = 1487534
INSIGHTS_RESULT_PAGE_SIZE = 500


class BadResultPage(Exception):
    """An insights results page that never came back as a list of row objects."""


def bad_result_page(body: t.Any) -> str | None:
    """Why a results page can't be read as rows, or None when it can."""
    if not isinstance(body, dict):
        return f"body is {type(body).__name__}, not an object"
    data = body.get("data")
    if not isinstance(data, list):
        return f"data is {type(data).__name__}, not a list"
    for index, row in enumerate(data):
        if not isinstance(row, dict):
            return f"row {index} is {type(row).__name__}, not an object"
    return None


def describe_body(body: t.Any, limit: int = 600) -> str:
    """A short, safe description of a page for the log: its keys and the start of its JSON."""
    if isinstance(body, dict) and isinstance(body.get("paging"), dict):
        body = {**body, "paging": {k: v for k, v in body["paging"].items() if k not in ("next", "previous")}}
    try:
        text = json.dumps(body, default=str)
    except (TypeError, ValueError):
        text = repr(body)
    text = re.sub(r"access_token=[^&\"'\s]+", "access_token=REDACTED", text)
    keys = sorted(body.keys()) if isinstance(body, dict) else None
    return f"keys={keys} json={text[:limit]}"


def job_windows(
    start: pendulum.Date,
    end: pendulum.Date,
    days_per_job: int,
    time_increment_days: int,
    is_monthly: bool,
) -> t.Iterator[tuple[pendulum.Date, pendulum.Date]]:
    """Inclusive (since, until) windows from start to end, one async job each: calendar
    months for a monthly report, else days_per_job days rounded down to a multiple of
    time_increment_days (at least one increment)."""
    if is_monthly:
        since = start
        while since <= end:
            yield since, min(since.end_of("month"), end)
            since = since.add(months=1).start_of("month")
        return
    size = max(time_increment_days, days_per_job - days_per_job % time_increment_days)
    since = start
    while since <= end:
        until = min(since.add(days=size - 1), end)
        yield since, until
        since = until.add(days=1)


# Rows waiting between the reading threads and the thread that writes them.
PARALLEL_QUEUE_ROWS = 2000
# Connections kept open to Meta (reading threads, jobs started ahead).
HTTP_POOL_SIZE = 32


class AccountReadFailed(Exception):
    """An account thread's error, handed to the thread that writes the rows."""

    def __init__(self, account_id: str, error: BaseException) -> None:
        super().__init__(account_id, error)
        self.account_id = account_id
        self.error = error


class InsightsJobTooLarge(Exception):
    """The job asked for too much data, or did not finish in time: ask for fewer days."""


class AdsInsightStream(Stream):
    name = "adsinsights"
    replication_method = REPLICATION_INCREMENTAL
    replication_key = "date_start"

    def __init__(self, *args, **kwargs) -> None:  # noqa: ANN002, ANN003
        """Initialize the stream."""
        self._report_definition = kwargs.pop("report_definition")
        kwargs["name"] = f"{self.name}_{self._report_definition['name']}"
        super().__init__(*args, **kwargs)
        self._current_account_id = None

    @property
    def primary_keys(self) -> t.Sequence[str] | None:
        level = self._report_definition["level"]
        base_keys = ["date_start", "account_id"]
        
        # Add the appropriate ID field based on the level
        if level == "campaign":
            base_keys.append("campaign_id")
        elif level == "adset":
            base_keys.append("adset_id")
        elif level == "ad":
            base_keys.append("ad_id")
        
        return base_keys + self._report_definition["breakdowns"]

    @primary_keys.setter
    def primary_keys(self, new_value: list[str] | None) -> None:
        """Set primary key(s) for the stream.

        Args:
            new_value: TODO
        """
        self._primary_keys = new_value

    @property
    def current_account_id(self) -> str:
        """Get the current account ID being processed.

        Returns:
            The current account ID, falling back to the configured account_id.
        """
        return self._current_account_id or self.config["account_id"]

    @staticmethod
    def _get_datatype(field: str) -> th.JSONTypeHelper | None:
        d_type = AdsInsights._field_types[field]  # noqa: SLF001
        if d_type == "string":
            return th.StringType()
        if d_type.startswith("list"):
            sub_props: list[th.Property]
            if "AdsActionStats" in d_type:
                sub_props = [
                    th.Property(field.replace("field_", ""), th.StringType())
                    for field in list(AdsActionStats.Field.__dict__)
                    if field not in EXCLUDED_FIELDS
                ]
                return th.ArrayType(th.ObjectType(*sub_props))
            if "AdsHistogramStats" in d_type:
                sub_props = []
                for f in list(AdsHistogramStats.Field.__dict__):
                    if f not in EXCLUDED_FIELDS:
                        clean_field = f.replace("field_", "")
                        if AdsHistogramStats._field_types[clean_field] == "string":  # noqa: SLF001
                            sub_props.append(th.Property(clean_field, th.StringType()))
                        else:
                            sub_props.append(
                                th.Property(
                                    clean_field,
                                    th.ArrayType(th.IntegerType()),
                                ),
                            )
                return th.ArrayType(th.ObjectType(*sub_props))
            return th.ArrayType(th.ObjectType())
        msg = f"Type not found for field: {field}"
        raise RuntimeError(msg)

    @property
    @lru_cache  # noqa: B019
    def schema(self) -> dict:
        properties: list[th.Property] = []
        columns = list(AdsInsights.Field.__dict__)[1:]
        for field in columns:
            if field in EXCLUDED_FIELDS:
                continue
            if data_type := self._get_datatype(field):
                properties.append(th.Property(field, data_type))

        properties.extend(
            [
                th.Property(breakdown, th.StringType())
                for breakdown in self._report_definition["breakdowns"]
            ],
        )

        properties.append(th.Property("run_id", th.IntegerType()))

        return th.PropertiesList(*properties).to_dict()

    def _initialize_client(self) -> None:
        self._init_api()
        self.account = self._load_account(self.current_account_id)

    def _init_api(self) -> None:
        api = FacebookAdsApi.init(
            access_token=self.config["access_token"],
            timeout=300,
            api_version=self.config["api_version"],
        )
        # Jobs and their result pages are read from several threads at once.
        session = getattr(getattr(api, "_session", None), "requests", None)
        if session is not None:
            session.mount("https://", requests.adapters.HTTPAdapter(pool_connections=4, pool_maxsize=HTTP_POOL_SIZE))
        fb_user.User(fbid="me")

    def _load_account(self, account_id: str) -> AdAccount:
        account = AdAccount(f"act_{account_id}").api_get()
        if not account:
            msg = f"Couldn't find account with id {account_id}"
            raise RuntimeError(msg)
        return account

    def _retry_wait(self, retry_count: int, fb_err: FacebookRequestError | None) -> float:
        """Seconds before the next try (retry_count counts from 1): minutes for a rate limit, at
        least what Meta's usage headers name; seconds for a passing error (throttle.retry_wait)."""
        if fb_err is None:
            return throttle.retry_wait(retry_count - 1, throttled=False)
        info = self._extract_facebook_error_info(fb_err)
        status_attr = getattr(fb_err, "http_status", None)
        status = status_attr() if callable(status_attr) else status_attr
        headers_attr = getattr(fb_err, "http_headers", None)
        headers = headers_attr() if callable(headers_attr) else headers_attr
        throttled = throttle.is_throttle(info.get("code"), info.get("error_subcode"), status if isinstance(status, int) else None)
        return throttle.retry_wait(retry_count - 1, throttled=throttled, headers=headers)

    def _run_job_to_completion(
        self,
        params: dict,
        account: AdAccount | None = None,
        stop: threading.Event | None = None,
    ) -> None:
        account = account if account is not None else self.account
        max_retries = 8
        base_backoff = 2
        retry_count = 0
        retryable_codes = INSIGHTS_RETRYABLE_CODES

        chain_started = time.monotonic()
        while retry_count < max_retries:
            try:
                job = self._start_job(account, params)
                status = None
                time_start = time.time()

                while status != "Job Completed":
                    duration = time.time() - time_start
                    try:
                        job = job.api_get()
                    except FacebookRequestError as fb_err:
                        error_info = self._extract_facebook_error_info(fb_err)
                        code = error_info.get("code")
                        subcode = error_info.get("error_subcode")
                        is_transient = error_info.get("is_transient", False)
                        message = error_info.get("message", "Unknown")

                        self.logger.warning("Facebook API error: %s", json.dumps(error_info))

                        if is_transient or code in retryable_codes:
                            retry_count += 1
                            sleep_time = self._retry_wait(retry_count, fb_err)
                            self.logger.warning(
                                "Retryable Facebook error (code %s): %s. Retrying %d/%d after %s seconds.",
                                code, message, retry_count, max_retries, sleep_time
                            )
                            time.sleep(sleep_time)
                            break  # Retry outer job loop
                        elif code == 100 and subcode == INSIGHTS_TOO_MUCH_DATA_SUBCODE:
                            raise InsightsJobTooLarge(message) from fb_err
                        elif code == 100 and subcode == 33:
                            fields = params.get("fields", [])
                            self.logger.warning(
                                "❌ Facebook error 100/33 (Unsupported Post Request): %s\n"
                                "This may be due to invalid fields or permissions. Fields in this request:\n%s",
                                message, fields
                            )
                            return None  # Skip this job entirely
                        else:
                            raise  # Fatal Facebook error

                    except TypeError as e:
                        retry_count += 1
                        sleep_time = min(base_backoff ** retry_count, 300)
                        self.logger.warning(
                            "TypeError during job.api_get(): %s. Retrying %d/%d after %s seconds.",
                            str(e), retry_count, max_retries, sleep_time
                        )
                        time.sleep(sleep_time)
                        break

                    status = job[AdReportRun.Field.async_status]
                    percent_complete = job[AdReportRun.Field.async_percent_completion]
                    job_id = job["id"]

                    self.logger.info(
                        "%s for %s - %s. %s%% done.",
                        status,
                        params["time_range"]["since"],
                        params["time_range"]["until"],
                        percent_complete,
                    )

                    if status == "Job Completed":
                        return job
                    if status == "Job Failed":
                        raise RuntimeError(f"Job {job_id} failed: {dict(job)}")

                    if duration > INSIGHTS_MAX_WAIT_TO_START_SECONDS and percent_complete == 0:
                        raise RuntimeError(
                            f"Insights job {job_id} did not start after {INSIGHTS_MAX_WAIT_TO_START_SECONDS} seconds."
                        )
                    if duration > INSIGHTS_MAX_WAIT_TO_FINISH_SECONDS:
                        raise InsightsJobTooLarge(
                            f"Insights job {job_id} did not complete after {INSIGHTS_MAX_WAIT_TO_FINISH_SECONDS // 60} minutes."
                        )

                    if stop is not None and stop.is_set():
                        raise JobCancelled(job_id)
                    self.logger.info("Sleeping for %s seconds...", SLEEP_TIME_INCREMENT)
                    time.sleep(SLEEP_TIME_INCREMENT)

            except (RuntimeError, FacebookRequestError) as e:
                if isinstance(e, FacebookRequestError) and e.api_error_subcode() == INSIGHTS_TOO_MUCH_DATA_SUBCODE:
                    raise InsightsJobTooLarge(e.api_error_message()) from e
                if getattr(e, "given_up", False):
                    raise  # _start_job retried it already, and said so
                retry_count += 1
                spent = time.monotonic() - chain_started
                if retry_count >= max_retries or spent > request_failed.CALL_RETRY_BUDGET_SECONDS:
                    self.logger.error("Job failed after all retries. Error: %s", str(e))
                    if isinstance(e, FacebookRequestError):
                        self._log_request_failed(e, account, params, retry_count, spent)
                    raise
                sleep_time = self._retry_wait(retry_count, e if isinstance(e, FacebookRequestError) else None)
                self.logger.warning("Outer retry after error: %s. Retrying %d/%d after %s seconds.",
                                    str(e), retry_count, max_retries, sleep_time)
                time.sleep(sleep_time)

        raise RuntimeError("Job failed to complete after all retries.")

    def _start_job(self, account: AdAccount, params: dict) -> AdReportRun:
        """Start an async insights job. Meta answering with a passing error (HTTP 5xx, codes 1 and
        2, is_transient, a rate limit) is retried with backoff for up to
        request_failed.CALL_RETRY_BUDGET_SECONDS; anything else, or still failing then, is given
        up on with a REQUEST FAILED line (FourthRev, 2026-12-14: a 500 code 2 here failed the run
        without a single retry)."""
        started = time.monotonic()
        attempt = 0
        while True:
            attempt += 1
            try:
                return account.get_insights(params=params, is_async=True)
            except FacebookRequestError as fb_err:
                if fb_err.api_error_subcode() == INSIGHTS_TOO_MUCH_DATA_SUBCODE:
                    raise
                retryable, code, message = self._is_retryable_facebook_error(fb_err)
                wait = self._retry_wait(attempt, fb_err)
                spent = time.monotonic() - started
                if not retryable or spent + wait > request_failed.CALL_RETRY_BUDGET_SECONDS:
                    self._log_request_failed(fb_err, account, params, attempt, spent)
                    fb_err.given_up = True  # type: ignore[attr-defined]
                    raise
                self.logger.warning(
                    "Starting the insights job for %s - %s failed (code %s): %s. Retry %d in %.0f s.",
                    params["time_range"]["since"], params["time_range"]["until"], code, message, attempt, wait,
                )
                time.sleep(wait)

    def _log_request_failed(self, fb_err: FacebookRequestError, account: AdAccount, params: dict, attempts: int, seconds: float) -> None:
        """The REQUEST FAILED line for an insights call given up on (request_failed.line)."""
        status_attr = getattr(fb_err, "http_status", None)
        status = status_attr() if callable(status_attr) else status_attr
        context_attr = getattr(fb_err, "request_context", None)
        context = context_attr() if callable(context_attr) else context_attr
        path = (context or {}).get("path") if isinstance(context, dict) else None
        account_id = str(account.get_id() or "")
        self.logger.error(
            "%s",
            request_failed.line(
                stream=self.name,
                status=status if isinstance(status, int) else None,
                error=self._extract_facebook_error_info(fb_err),
                endpoint_path=request_failed.endpoint(path) or f"/{account_id}/insights",
                attempts=attempts,
                seconds=seconds,
                account_id=account_id.removeprefix("act_") or None,
                start_date=params.get("time_range", {}).get("since"),
                end_date=params.get("time_range", {}).get("until"),
            ),
        )

    def _extract_facebook_error_info(self, fb_err: FacebookRequestError) -> dict:
        """Normalize FacebookRequestError body into an error dict."""
        body_attr = getattr(fb_err, "body", None)
        body_value = body_attr() if callable(body_attr) else body_attr

        if isinstance(body_value, str):
            try:
                body_value = json.loads(body_value)
            except json.JSONDecodeError:
                return {}

        if isinstance(body_value, dict):
            error_info = body_value.get("error", {})
            if isinstance(error_info, dict):
                return error_info

        return {}

    def _is_retryable_facebook_error(self, fb_err: FacebookRequestError) -> tuple[bool, int | None, str]:
        error_info = self._extract_facebook_error_info(fb_err)
        code = error_info.get("code")
        is_transient = error_info.get("is_transient", False)
        message = error_info.get("message", str(fb_err))

        status = None
        status_attr = getattr(fb_err, "http_status", None)
        if callable(status_attr):
            status = status_attr()
        elif isinstance(status_attr, int):
            status = status_attr

        is_retryable = (
            (status is not None and status >= 500)
            or is_transient
            or code in INSIGHTS_RETRYABLE_CODES
        )
        return is_retryable, code, message

    def _iter_job_results_with_retry(
        self,
        job: AdReportRun,
        since: str,
        until: str,
    ) -> t.Iterator[dict]:
        """Yield a finished job's rows, one results page at a time.

        A page that fails (a retryable FacebookRequestError) or comes back without a list of row
        objects is fetched again from the same cursor, so a retry never sends rows twice. A bad
        page's shape is logged, so what Meta sent is on record.
        """
        api = job.get_api_assured()
        path = (job.get_id_assured(), "insights")
        after: str | None = None
        while True:
            params: dict[str, t.Any] = {"limit": INSIGHTS_RESULT_PAGE_SIZE}
            if after:
                params["after"] = after
            page = self._fetch_result_page(api, path, params, since, until)
            yield from page["data"]
            paging = page.get("paging") or {}
            next_after = (paging.get("cursors") or {}).get("after")
            if not paging.get("next") or not next_after:
                return
            after = next_after

    def _fetch_result_page(self, api: FacebookAdsApi, path: tuple, params: dict, since: str, until: str) -> dict:
        """One results page whose data is a list of row objects, retried on transient failures."""
        for attempt in range(1, INSIGHTS_RESULT_MAX_RETRIES + 1):
            try:
                body = api.call("GET", path, params=params).json()
            except FacebookRequestError as fb_err:
                is_retryable, code, message = self._is_retryable_facebook_error(fb_err)
                if not is_retryable or attempt >= INSIGHTS_RESULT_MAX_RETRIES:
                    raise
                sleep_time = self._retry_wait(attempt, fb_err)
                self.logger.warning(
                    "Transient error while fetching results for %s - %s (code=%s): %s. "
                    "Retrying the page %d/%d after %s seconds.",
                    since, until, code, message, attempt, INSIGHTS_RESULT_MAX_RETRIES, sleep_time,
                )
                time.sleep(sleep_time)
                continue

            problem = bad_result_page(body)
            if problem is None:
                return body
            self.logger.warning(
                "Bad results page for %s - %s (after=%s): %s. Body: %s. Retrying the page %d/%d.",
                since, until, params.get("after"), problem, describe_body(body), attempt, INSIGHTS_RESULT_MAX_RETRIES,
            )
            if attempt >= INSIGHTS_RESULT_MAX_RETRIES:
                raise BadResultPage(f"{problem} for {since} - {until} after {attempt} tries: {describe_body(body)}")
            time.sleep(self._retry_wait(attempt, None))

        raise RuntimeError("unreachable")


    def _get_selected_columns(self) -> list[str]:
        self.logger.info("********** METADATA CONTENT **********")
        self.logger.info("%s", self.metadata.items())
        self.logger.info("************************************")
        columns = [
            keys[1] for keys, data in self.metadata.items() if data.selected and len(keys) > 0
        ]
        self.logger.info("********** COLUMNS FROM METADATA **********")
        self.logger.info("%s", columns)
        self.logger.info("****************************************")
        if not columns and self.name == "adsinsights_default":
            # Get all schema properties except run_id
            columns = [prop for prop in self.schema["properties"] if prop != "run_id"]
            self.logger.info("********** USING ALL SCHEMA PROPERTIES **********")
            self.logger.info("%s", columns)
            self.logger.info("********************************************")
        return columns

    def _get_start_date(
        self,
        context: Context | None,
        starting_value: str | None = None,
    ) -> pendulum.Date:
        lookback_window = self._report_definition["lookback_window"]

        config_start_date = pendulum.parse(self.config["start_date"]).date()  # type: ignore[union-attr]
        if starting_value is None:
            starting_value = self.get_starting_replication_key_value(context)
        incremental_start_date = pendulum.parse(  # type: ignore[union-attr]
            starting_value,  # type: ignore[arg-type]
        ).date()
        lookback_start_date = incremental_start_date.subtract(days=lookback_window)

        # Don't use lookback if this is the first sync. Just start where the user requested.
        if config_start_date >= incremental_start_date:
            report_start = config_start_date
            self.logger.info("Using configured start_date as report start filter.")
        else:
            self.logger.info(
                "Incremental sync, applying lookback '%s' to the "
                "bookmark start_date '%s'. Syncing "
                "reports starting on '%s'.",
                lookback_window,
                incremental_start_date,
                lookback_start_date,
            )
            report_start = lookback_start_date

        # Facebook store metrics maximum of 37 months old. Any time range that
        # older that 37 months from current date would result in 400 Bad request
        # HTTP response.
        # https://developers.facebook.com/docs/marketing-api/reference/ad-account/insights/#overview
        today = pendulum.today().date()
        oldest_allowed_start_date = today.subtract(months=37)
        if report_start < oldest_allowed_start_date:
            report_start = oldest_allowed_start_date
            self.logger.info(
                "Report start date '%s' is older than 37 months. "
                "Using oldest allowed start date '%s' instead.",
                report_start,
                oldest_allowed_start_date,
            )
        return report_start

    def get_records(
        self,
        context: Context | None,
    ) -> t.Iterable[dict | tuple[dict, dict | None]]:
        """Get records from the stream.

        Accounts are read max_parallel_accounts at a time (default 1, one after another), and
        each account's job windows max_parallel_jobs at a time (default 1, in order). With both
        at 1 rows come account by account, window by window; otherwise they interleave. Only
        this (the SDK's) thread writes them.

        Args:
            context: The stream context.

        Yields:
            A record from the stream.
        """
        accounts_to_process = self._account_ids()

        self.logger.info("********** ACCOUNTS TO PROCESS **********")
        self.logger.info("%s", accounts_to_process)
        self.logger.info("************************************")

        # The same for every account: read once, before any thread starts.
        self._init_api()
        report_start = self._get_start_date(context)
        columns = self._report_columns()

        workers = max(1, int(self.config.get("max_parallel_accounts") or 1))
        workers = min(workers, len(accounts_to_process))
        try:
            if workers == 1:
                for account_id in accounts_to_process:
                    self._current_account_id = account_id
                    yield from self._account_records(account_id, report_start, columns)
                return
            self.logger.info("Reading %s accounts, %s at a time", len(accounts_to_process), workers)
            yield from self._parallel_records(accounts_to_process, report_start, columns, workers)
        finally:
            prefetcher = self._prefetcher()
            if prefetcher is not None:
                prefetcher.forget(self.name)

    def _account_ids(self) -> list[str]:
        account_ids_str = self.config.get("account_ids", "")
        if account_ids_str:
            return [aid.strip() for aid in account_ids_str.split(",") if aid.strip()]
        return [self.config["account_id"]]

    def _report_columns(self) -> list[str]:
        columns = self._get_selected_columns()
        # Breakdowns and run_id are not fields Meta takes.
        return [col for col in columns if col not in self._report_definition["breakdowns"] and col != "run_id"]

    def _tap_attr(self, name: str) -> t.Any:
        tap = self.__dict__.get("_tap")
        return getattr(tap, name, None) if tap is not None else None

    def _prefetcher(self) -> JobPrefetcher | None:
        return self._tap_attr("insights_prefetcher")

    def _parallel_records(
        self,
        account_ids: list[str],
        report_start: pendulum.Date,
        columns: list[str],
        workers: int,
    ) -> t.Iterator[dict]:
        """Every account's rows, `workers` accounts at a time. The first account to fail stops
        the others and its error is raised here, naming the account."""
        producers = [
            (account_id, lambda a=account_id: self._account_records(a, report_start, columns))
            for account_id in account_ids
        ]

        def wrap(account_id: str, error: BaseException) -> BaseException:
            return RuntimeError(f"Account act_{account_id}: {type(error).__name__}: {error}")

        yield from interleave(producers, workers, wrap)

    def _windows(self, report_start: pendulum.Date) -> list[tuple[pendulum.Date, pendulum.Date, int | str, int]]:
        """The report's job windows: (since, until, time_increment, min_days), the same for every
        account."""
        time_increment = self._report_definition.get("time_increment", "daily")
        time_increment_days = self._report_definition.get("time_increment_days", 1)
        is_monthly = time_increment == "monthly"

        config_end_date = self.config.get("end_date")
        sync_end_date = pendulum.today().date() if config_end_date is None else pendulum.parse(config_end_date).date()
        start = report_start.start_of("month") if is_monthly else report_start
        days_per_job = int(
            self._report_definition.get("days_per_job")
            or self.config.get("days_per_job")
            or time_increment_days
        )
        return [
            (
                since,
                until,
                "monthly" if is_monthly else time_increment_days,
                31 if is_monthly else time_increment_days,
            )
            for since, until in job_windows(start, sync_end_date, days_per_job, time_increment_days, is_monthly)
        ]

    def _account_records(
        self,
        account_id: str,
        report_start: pendulum.Date,
        columns: list[str],
    ) -> t.Iterator[dict]:
        """One account's rows: its job windows in order, or max_parallel_jobs at a time."""
        self.logger.info("********** PROCESSING ACCOUNT **********")
        self.logger.info("%s", account_id)
        self.logger.info("************************************")
        account = self._load_account(account_id)
        windows = self._windows(report_start)
        if windows:
            self.logger.info(
                "Account %s: %s to %s in %s jobs",
                account_id, windows[0][0].to_date_string(), windows[-1][1].to_date_string(), len(windows),
            )

        def window(since: pendulum.Date, until: pendulum.Date, increment: int | str, min_days: int) -> t.Iterator[dict]:
            yield from self._fetch_window(
                since,
                until,
                columns,
                time_increment=increment,
                min_days=min_days,
                account=account,
                key=(self.name, account_id, since.to_date_string(), until.to_date_string()),
            )

        jobs = max(1, int(self.config.get("max_parallel_jobs") or 1))
        jobs = min(jobs, len(windows))
        if jobs <= 1:
            for since, until, increment, min_days in windows:
                yield from window(since, until, increment, min_days)
            return

        inflight = self._tap_attr("insights_inflight")

        def gated(*args: t.Any) -> t.Iterator[dict]:
            if inflight is None:
                yield from window(*args)
                return
            inflight.acquire()
            try:
                yield from window(*args)
            finally:
                inflight.release()

        producers = [(w[:2], lambda w=w: gated(*w)) for w in windows]
        yield from interleave(producers, jobs, lambda _label, error: error)

    def _params(
        self,
        since: pendulum.Date,
        until: pendulum.Date,
        columns: list[str],
        time_increment: int | str,
    ) -> dict:
        return {
            "level": self._report_definition["level"],
            "action_breakdowns": self._report_definition["action_breakdowns"],
            "action_report_time": self._report_definition["action_report_time"],
            "breakdowns": self._report_definition["breakdowns"],
            "fields": columns,
            "time_increment": time_increment,
            "limit": INSIGHTS_RESULT_PAGE_SIZE,
            "action_attribution_windows": [
                self._report_definition["action_attribution_windows_view"],
                self._report_definition["action_attribution_windows_click"],
            ],
            "use_unified_attribution_setting": True,
            "time_range": {
                "since": since.to_date_string(),
                "until": until.to_date_string(),
            },
        }

    def prefetch_plan(self, stop: threading.Event) -> list[tuple[tuple, t.Callable[[], t.Any]]]:
        """This report's top-level jobs for every account, as (key, start-and-wait), window by
        window across the accounts: what get_records will ask for, so they can start early."""
        accounts = self._account_ids()
        starting_value = self._bookmark_preview()
        if not starting_value:
            return []
        report_start = self._get_start_date(None, starting_value=starting_value)
        columns = self._report_columns()
        plan = []
        for since, until, increment, _min_days in self._windows(report_start):
            params = self._params(since, until, columns, increment)
            for account_id in accounts:
                key = (self.name, account_id, since.to_date_string(), until.to_date_string())
                plan.append((
                    key,
                    lambda p=params, a=account_id: self._run_job_to_completion(p, account=AdAccount(f"act_{a}"), stop=stop),
                ))
        return plan

    def _bookmark_preview(self) -> str | None:
        """The starting value the SDK will write when this stream syncs (its bookmark, or
        start_date when that is later), read without writing it."""
        state = (self.tap_state.get("bookmarks") or {}).get(self.name) or {}
        value = None
        if state.get("replication_key") == self.replication_key:
            value = state.get("replication_key_value")
        start = self.config.get("start_date")
        if start:
            value = self.compare_start_date(value, start) if value else start
        return value

    def _fetch_window(
        self,
        since: pendulum.Date,
        until: pendulum.Date,
        columns: list[str],
        *,
        time_increment: int | str,
        min_days: int,
        account: AdAccount | None = None,
        key: tuple | None = None,
    ) -> t.Iterator[dict]:
        """One async job for since..until (inclusive). When Meta says it is too much data, or
        it does not finish in time, the window is split in two (on increment boundaries). A job
        the prefetcher already started (by key) is used when it has."""
        self.logger.info("********** FETCHING DATE RANGE **********")
        self.logger.info("From: %s\nTo: %s", since, until)
        self.logger.info("************************************")
        params = self._params(since, until, columns, time_increment)
        days = (until - since).in_days() + 1
        prefetcher = self._prefetcher() if key is not None else None
        try:
            taken, job = prefetcher.take(key) if prefetcher is not None else (False, None)
            if taken:
                self.logger.info("Insights job for %s - %s was started ahead.", since, until)
            else:
                job = self._run_job_to_completion(params, account=account)  # type: ignore[func-returns-value]
        except InsightsJobTooLarge as exc:
            if days <= min_days:
                raise RuntimeError(f"Insights job for {since} - {until} failed: {exc}") from exc
            half = max(min_days, (days // 2) - (days // 2) % min_days)
            middle = since.add(days=half - 1)
            self.logger.warning(
                "Insights job for %s - %s asked for too much (%s); splitting into %s - %s and %s - %s.",
                since, until, exc, since, middle, middle.add(days=1), until,
            )
            yield from self._fetch_window(since, middle, columns, time_increment=time_increment, min_days=min_days, account=account)
            yield from self._fetch_window(middle.add(days=1), until, columns, time_increment=time_increment, min_days=min_days, account=account)
            return
        if job is None:
            return  # skipped for a known non-retryable request issue
        sent = False
        try:
            for row in self._iter_job_results_with_retry(
                job=job,
                since=params["time_range"]["since"],
                until=params["time_range"]["until"],
            ):
                sent = True
                yield row
        except FacebookRequestError as err:
            if not taken or sent:
                raise
            # A job started ahead whose results Meta no longer serves: run it again.
            self.logger.warning("Results of the job started ahead for %s - %s failed (%s); running it again.", since, until, err)
            job = self._run_job_to_completion(params, account=account)
            if job is not None:
                yield from self._iter_job_results_with_retry(job=job, since=params["time_range"]["since"], until=params["time_range"]["until"])


class JobCancelled(Exception):
    """The tap is finishing: a job started ahead stops waiting."""


def interleave(
    producers: list[tuple[t.Any, t.Callable[[], t.Iterable[t.Any]]]],
    workers: int,
    wrap: t.Callable[[t.Any, BaseException], BaseException],
) -> t.Iterator[t.Any]:
    """Every producer's items, `workers` producers at a time (in order of the list), through a
    bounded queue to the calling thread. The first producer to fail stops the others; its error,
    through wrap(label, error), is raised here."""
    rows: queue.Queue = queue.Queue(maxsize=PARALLEL_QUEUE_ROWS)
    stop = threading.Event()
    done = object()

    def put(item: t.Any) -> None:
        while not stop.is_set():
            try:
                rows.put(item, timeout=1)
                return
            except queue.Full:
                continue

    def read(label: t.Any, produce: t.Callable[[], t.Iterable[t.Any]]) -> None:
        try:
            for row in produce():
                if stop.is_set():
                    return
                put(row)
        except BaseException as exc:  # noqa: BLE001 - handed to the calling thread
            put(AccountReadFailed(label, exc))
        finally:
            put(done)

    pool = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="insights")
    try:
        for label, produce in producers:
            pool.submit(read, label, produce)
        remaining = len(producers)
        while remaining:
            item = rows.get()
            if item is done:
                remaining -= 1
            elif isinstance(item, AccountReadFailed):
                stop.set()
                raise wrap(item.account_id, item.error) from item.error
            else:
                yield item
    finally:
        stop.set()
        pool.shutdown(wait=True, cancel_futures=True)


class JobPrefetcher:
    """Starts the insights jobs of the reports still to come, `workers` at a time, so Meta's
    async waits overlap the reading of earlier ones. At most `ahead` jobs are started and not
    yet taken. A job is taken by its key (stream, account, since, until); a key not started yet
    is the stream's to run itself, so no reader ever waits on one that has not started."""

    def __init__(self, workers: int, ahead: int, logger: t.Any) -> None:
        self.stop = threading.Event()
        self._pool = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="insights-ahead")
        self._slots = threading.Semaphore(max(ahead, workers))
        self._lock = threading.Lock()
        self._futures: dict[tuple, t.Any] = {}
        self._claimed: set[tuple] = set()
        self._planned: set[tuple] = set()
        self._logger = logger
        self._thread: threading.Thread | None = None
        self.taken = 0

    def start(self, plan: list[tuple[tuple, t.Callable[[], t.Any]]]) -> None:
        self._planned = {key for key, _ in plan}
        self._thread = threading.Thread(target=self._dispatch, args=(plan,), name="insights-ahead-dispatch", daemon=True)
        self._thread.start()

    def _dispatch(self, plan: list[tuple[tuple, t.Callable[[], t.Any]]]) -> None:
        for key, fn in plan:
            while not self._slots.acquire(timeout=1):
                if self.stop.is_set():
                    return
            with self._lock:
                if self.stop.is_set() or key in self._claimed:
                    self._slots.release()
                    if self.stop.is_set():
                        return
                    continue
                self._futures[key] = self._pool.submit(fn)

    def take(self, key: tuple) -> tuple[bool, t.Any]:
        """(True, the job) when it was started ahead (its error is raised here), else (False, None)."""
        with self._lock:
            future = self._futures.pop(key, None)
            if future is None:
                self._claimed.add(key)
                return False, None
        if future.cancel():
            self._slots.release()
            return False, None
        try:
            job = future.result()
        finally:
            self._slots.release()
        self.taken += 1
        return True, job

    def forget(self, stream_name: str) -> None:
        """The stream finished: its jobs not taken free their places."""
        with self._lock:
            self._claimed.update(k for k in self._planned if k[0] == stream_name)
            for key in [k for k in self._futures if k[0] == stream_name]:
                future = self._futures.pop(key)
                if future.cancel():
                    self._slots.release()
                else:
                    future.add_done_callback(lambda _f: self._slots.release())

    def close(self) -> None:
        self.stop.set()
        with self._lock:
            for future in self._futures.values():
                future.cancel()
            self._futures.clear()
        self._pool.shutdown(wait=True, cancel_futures=True)
        if self._thread is not None:
            self._thread.join(timeout=5)
