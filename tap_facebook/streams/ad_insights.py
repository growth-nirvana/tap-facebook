"""Stream class for AdInsights."""

from __future__ import annotations

import queue
import threading
import time
import typing as t
from concurrent.futures import ThreadPoolExecutor
from functools import lru_cache

import facebook_business.adobjects.user as fb_user
import pendulum
import json
from facebook_business.adobjects.adaccount import AdAccount
from facebook_business.adobjects.adreportrun import AdReportRun
from facebook_business.adobjects.adsactionstats import AdsActionStats
from facebook_business.adobjects.adshistogramstats import AdsHistogramStats
from facebook_business.adobjects.adsinsights import AdsInsights
from facebook_business.exceptions import FacebookRequestError
from facebook_business.api import FacebookAdsApi

from singer_sdk import typing as th

from singer_sdk.streams.core import REPLICATION_INCREMENTAL, Stream

from tap_facebook import throttle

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


# Rows waiting between the account threads and the thread that writes them.
PARALLEL_QUEUE_ROWS = 2000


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
        FacebookAdsApi.init(
            access_token=self.config["access_token"],
            timeout=300,
            api_version=self.config["api_version"],
        )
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

    def _run_job_to_completion(self, params: dict, account: AdAccount | None = None) -> None:
        account = account if account is not None else self.account
        max_retries = 8
        base_backoff = 2
        retry_count = 0
        retryable_codes = INSIGHTS_RETRYABLE_CODES

        while retry_count < max_retries:
            try:
                job = account.get_insights(
                    params=params,
                    is_async=True,
                )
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

                    self.logger.info("Sleeping for %s seconds...", SLEEP_TIME_INCREMENT)
                    time.sleep(SLEEP_TIME_INCREMENT)

            except (RuntimeError, FacebookRequestError) as e:
                if isinstance(e, FacebookRequestError) and e.api_error_subcode() == INSIGHTS_TOO_MUCH_DATA_SUBCODE:
                    raise InsightsJobTooLarge(e.api_error_message()) from e
                retry_count += 1
                if retry_count >= max_retries:
                    self.logger.error("Job failed after all retries. Error: %s", str(e))
                    raise
                sleep_time = self._retry_wait(retry_count, e if isinstance(e, FacebookRequestError) else None)
                self.logger.warning("Outer retry after error: %s. Retrying %d/%d after %s seconds.",
                                    str(e), retry_count, max_retries, sleep_time)
                time.sleep(sleep_time)

        raise RuntimeError("Job failed to complete after all retries.")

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
        """Yield job results with retry for transient Facebook API failures."""

        for attempt in range(1, INSIGHTS_RESULT_MAX_RETRIES + 1):
            try:
                for obj in job.get_result(params={"limit": INSIGHTS_RESULT_PAGE_SIZE}):
                    yield obj.export_all_data()
                return
            except FacebookRequestError as fb_err:
                is_retryable, code, message = self._is_retryable_facebook_error(fb_err)
                if not is_retryable or attempt >= INSIGHTS_RESULT_MAX_RETRIES:
                    raise

                sleep_time = self._retry_wait(attempt, fb_err)
                self.logger.warning(
                    "Transient error while fetching results for %s - %s (code=%s): %s. "
                    "Retrying %d/%d after %s seconds.",
                    since,
                    until,
                    code,
                    message,
                    attempt,
                    INSIGHTS_RESULT_MAX_RETRIES,
                    sleep_time,
                )
                time.sleep(sleep_time)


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
    ) -> pendulum.Date:
        lookback_window = self._report_definition["lookback_window"]

        config_start_date = pendulum.parse(self.config["start_date"]).date()  # type: ignore[union-attr]
        incremental_start_date = pendulum.parse(  # type: ignore[union-attr]
            self.get_starting_replication_key_value(context),  # type: ignore[arg-type]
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

        Accounts are read max_parallel_accounts at a time (default 1, one after another). Each
        account's own jobs stay in order; rows of different accounts interleave.

        Args:
            context: The stream context.

        Yields:
            A record from the stream.
        """
        # Process accounts - either from account_ids or single account_id
        account_ids_str = self.config.get("account_ids", "")
        accounts_to_process = [aid.strip() for aid in account_ids_str.split(",") if aid.strip()] if account_ids_str else [self.config["account_id"]]
        
        self.logger.info("********** ACCOUNTS TO PROCESS **********")
        self.logger.info("%s", accounts_to_process)
        self.logger.info("************************************")

        # The same for every account: read once, before any thread starts.
        self._init_api()
        report_start = self._get_start_date(context)
        columns = self._get_selected_columns()
        # >>> FIX: Remove breakdowns and run_id from columns
        columns = [col for col in columns if col not in self._report_definition["breakdowns"] and col != "run_id"]

        workers = max(1, int(self.config.get("max_parallel_accounts") or 1))
        workers = min(workers, len(accounts_to_process))
        if workers == 1:
            for account_id in accounts_to_process:
                self._current_account_id = account_id
                yield from self._account_records(account_id, report_start, columns)
            return
        self.logger.info("Reading %s accounts, %s at a time", len(accounts_to_process), workers)
        yield from self._parallel_records(accounts_to_process, report_start, columns, workers)

    def _parallel_records(
        self,
        account_ids: list[str],
        report_start: pendulum.Date,
        columns: list[str],
        workers: int,
    ) -> t.Iterator[dict]:
        """Every account's rows, `workers` accounts at a time. Rows go through a bounded queue to
        this (the SDK's) thread, which writes them. The first account to fail stops the others
        and its error is raised here, naming the account."""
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

        def read(account_id: str) -> None:
            try:
                for row in self._account_records(account_id, report_start, columns):
                    if stop.is_set():
                        return
                    put(row)
            except BaseException as exc:  # noqa: BLE001 - handed to the SDK thread
                put(AccountReadFailed(account_id, exc))
            finally:
                put(done)

        pool = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="insights")
        try:
            for account_id in account_ids:
                pool.submit(read, account_id)
            remaining = len(account_ids)
            while remaining:
                item = rows.get()
                if item is done:
                    remaining -= 1
                elif isinstance(item, AccountReadFailed):
                    stop.set()
                    raise RuntimeError(
                        f"Account act_{item.account_id}: {type(item.error).__name__}: {item.error}"
                    ) from item.error
                else:
                    yield item
        finally:
            stop.set()
            pool.shutdown(wait=True, cancel_futures=True)

    def _account_records(
        self,
        account_id: str,
        report_start: pendulum.Date,
        columns: list[str],
    ) -> t.Iterator[dict]:
        """One account's rows, every job window in order."""
        self.logger.info("********** PROCESSING ACCOUNT **********")
        self.logger.info("%s", account_id)
        self.logger.info("************************************")
        account = self._load_account(account_id)

        # Handle time increment - can be either days or 'monthly'
        time_increment = self._report_definition.get("time_increment", "daily")
        time_increment_days = self._report_definition.get("time_increment_days", 1)

        is_monthly = time_increment == "monthly"

        # Handle end_date being None
        config_end_date = self.config.get("end_date")
        if config_end_date is None:
            self.logger.info("********** END DATE CONFIG **********")
            self.logger.info("end_date is None, using today's date")
            self.logger.info("************************************")
            sync_end_date = pendulum.today().date()
        else:
            sync_end_date = pendulum.parse(config_end_date).date()

        account_start = report_start.start_of("month") if is_monthly else report_start

        self.logger.info("********** DATE RANGE FOR ACCOUNT **********")
        self.logger.info(
            "Account: %s\nFrom: %s\nTo: %s",
            account_id,
            account_start.to_date_string(),
            sync_end_date.to_date_string()
        )
        self.logger.info("************************************")

        days_per_job = int(
            self._report_definition.get("days_per_job")
            or self.config.get("days_per_job")
            or time_increment_days
        )
        for since, until in job_windows(account_start, sync_end_date, days_per_job, time_increment_days, is_monthly):
            yield from self._fetch_window(
                since,
                until,
                columns,
                time_increment="monthly" if is_monthly else time_increment_days,
                min_days=31 if is_monthly else time_increment_days,
                account=account,
            )

    def _fetch_window(
        self,
        since: pendulum.Date,
        until: pendulum.Date,
        columns: list[str],
        *,
        time_increment: int | str,
        min_days: int,
        account: AdAccount | None = None,
    ) -> t.Iterator[dict]:
        """One async job for since..until (inclusive). When Meta says it is too much data, or
        it does not finish in time, the window is split in two (on increment boundaries)."""
        self.logger.info("********** FETCHING DATE RANGE **********")
        self.logger.info("From: %s\nTo: %s", since, until)
        self.logger.info("************************************")
        params = {
            "level": self._report_definition["level"],
            "action_breakdowns": self._report_definition["action_breakdowns"],
            "action_report_time": self._report_definition["action_report_time"],
            "breakdowns": self._report_definition["breakdowns"],
            "fields": columns,
            "time_increment": time_increment,
            "limit": 100,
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
        self.logger.info("********** API REQUEST PARAMS **********")
        self.logger.info("%s", params)
        self.logger.info("************************************")
        days = (until - since).in_days() + 1
        try:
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
        yield from self._iter_job_results_with_retry(
            job=job,
            since=params["time_range"]["since"],
            until=params["time_range"]["until"],
        )
