"""REST client handling, including facebookStream base class."""

from __future__ import annotations

import abc
import json
import typing as t
from datetime import datetime
from http import HTTPStatus
import time
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse
import uuid

import backoff
import pendulum
import random
import requests
from singer_sdk.authenticators import BearerTokenAuthenticator
from singer_sdk.exceptions import FatalAPIError, RetriableAPIError
from singer_sdk.helpers.jsonpath import extract_jsonpath
from singer_sdk.streams import RESTStream

from tap_facebook import request_failed, throttle

if t.TYPE_CHECKING:
    from singer_sdk.helpers.types import Context


class FacebookStream(RESTStream):
    """facebook stream class."""

    # add account id in the url
    # path and fields will be added to this url in streams.pys

    # Class variable to store the run_id shared across all streams
    _shared_run_id = None

    # Rows asked for per page. Halved (down to 1) when Meta answers "Please reduce the amount of
    # data you're asking for" (throttle.wants_smaller_page), then doubled back toward page_size
    # after PAGE_GROW_AFTER pages in a row that Meta answered. A page that stays small for the
    # rest of the account costs the same ~0.4 s per request for a 25th of the rows: UAG's
    # creatives (aria_88, 2026-12-01) ran 3 h at one row a page, four runs in a row, and never
    # finished; the same stream had finished in 15 minutes at full pages the day before.
    page_size = 25
    PAGE_GROW_AFTER = 3

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self._current_account_id = None
        
        # Generate a unique run_id for this tap run if not already set
        if FacebookStream._shared_run_id is None:
            FacebookStream._shared_run_id = int(datetime.now().timestamp() * 1000)
            self.logger.info("Generated new run_id: %s", FacebookStream._shared_run_id)

    @property
    def run_id(self) -> str:
        """Return the unique run_id for this tap run."""
        if FacebookStream._shared_run_id is None:
            FacebookStream._shared_run_id = int(datetime.now().timestamp() * 1000)
            self.logger.info("Generated new run_id in property: %s", FacebookStream._shared_run_id)
        return FacebookStream._shared_run_id

    @property
    def url_base(self) -> str:
        version: str = self.config["api_version"]
        account_id: str = self.current_account_id
        return f"https://graph.facebook.com/{version}/act_{account_id}"

    @property
    def current_account_id(self) -> str:
        """Get the current account ID being processed."""
        return self._current_account_id or self.config["account_id"]

    records_jsonpath = "$.data[*]"  # Or override `parse_response`.
    next_page_token_jsonpath = "$.paging.cursors.after"  # noqa: S105

    tolerated_http_errors: list[int] = []  # noqa: RUF012

    @property
    def authenticator(self) -> BearerTokenAuthenticator:
        """Return a new authenticator object.

        Returns:
            An authenticator instance.
        """
        return BearerTokenAuthenticator.create_for_stream(
            self,
            token=self.config["access_token"],
        )

    def get_next_page_token(
        self,
        response: requests.Response,
        previous_token: t.Any | None,  # noqa: ARG002, ANN401
    ) -> t.Any | None:  # noqa: ANN401
        """Return a token for identifying next page or None if no more pages.

        Args:
            response: The HTTP ``requests.Response`` object.
            previous_token: The previous page token value.

        Returns:
            The next pagination token.
        """
        if not self.next_page_token_jsonpath:
            return response.headers.get("X-Next-Page", None)

        all_matches = extract_jsonpath(
            self.next_page_token_jsonpath,
            response.json(),
        )
        return next(iter(all_matches), None)

    def get_url_params(
        self,
        context: Context | None,  # noqa: ARG002
        next_page_token: t.Any | None,  # noqa: ANN401
    ) -> dict[str, t.Any]:
        """Return a dictionary of values to be used in URL parameterization.

        Args:
            context: The stream context.
            next_page_token: The next page index or value.

        Returns:
            A dictionary of URL query parameters.
        """
        params: dict = {"limit": self.page_limit}
        if next_page_token is not None:
            params["after"] = next_page_token
        if self.replication_key:
            params["sort"] = "asc"
            params["order_by"] = self.replication_key

        return params

    def validate_response(self, response: requests.Response) -> None:
        """Validate HTTP response.

        Raises:
            FatalAPIError: If the request is not retriable.
            RetriableAPIError: If the request is retriable.
        """
        full_path = urlparse(response.url).path

        status_code = response.status_code

        try:
            error_json = response.json().get("error", {})
            self.logger.debug("Full Facebook error JSON: %s", json.dumps(error_json, indent=2))
        except Exception:
            error_json = {}

        error_code = error_json.get("code")
        error_subcode = error_json.get("error_subcode")
        error_message = error_json.get("message", "")
        is_transient = error_json.get("is_transient", False)

        retryable_codes = {368, *throttle.TRANSIENT_CODES, *throttle.THROTTLE_CODES}

        # Handle specific case of inaccessible/deleted objects (code 100, subcode 33)
        if error_code == 100 and error_subcode == 33:
            self.logger.info(
                "Skipping inaccessible or deleted object: %s (path: %s)",
                error_message,
                full_path,
            )
            return

        if status_code in self.tolerated_http_errors:
            self.logger.info(
                "%s Tolerated Status Code (Reason: %s) for path: %s",
                status_code, response.reason, full_path
            )
            return

        if (
            status_code >= 500
            or status_code == 429
            or error_code in retryable_codes
            or error_subcode in throttle.TRANSIENT_SUBCODES
            or is_transient
            or "temporarily" in error_message.lower()
            or "too many calls" in error_message.lower()
            or "request limit" in error_message.lower()
        ):
            self.logger.warning(
                "Retryable Facebook error (code %s): %s",
                error_code,
                error_message,
            )
            msg = (
                f"Retriable error {status_code} (code {error_code}): "
                f"{error_message} | path: {full_path}"
            )
            raise RetriableAPIError(msg, response)

        if 400 <= status_code < 500:
            msg = (
                f"{status_code} Client Error: {error_message} "
                f"(Reason: {response.reason}) for path: {full_path}"
            )
            raise FatalAPIError(msg)

        if status_code >= 500:
            msg = (
                f"{status_code} Server Error: {error_message} "
                f"(Reason: {response.reason}) for path: {full_path}"
            )
            raise RetriableAPIError(msg, response)

    def backoff_max_tries(self) -> int:
        """The number of attempts before giving up when retrying requests.

        Setting to None will retry indefinitely.

        Returns:
            int: limit
        """
        return 20

    def request_decorator(self, func: t.Callable) -> t.Callable:
        """singer_sdk's retry of a request, with two changes: one call is retried for at most
        request_failed.CALL_RETRY_BUDGET_SECONDS in all (20 tries of /me/adaccounts took 74
        minutes, 2026-12-14), and a call given up on logs a REQUEST FAILED line saying what Meta
        answered."""
        return backoff.on_exception(
            self.backoff_wait_generator,
            (
                ConnectionResetError,
                RetriableAPIError,
                requests.exceptions.Timeout,
                requests.exceptions.ConnectionError,
                requests.exceptions.ChunkedEncodingError,
                requests.exceptions.ContentDecodingError,
            ),
            max_tries=self.backoff_max_tries,
            max_time=request_failed.CALL_RETRY_BUDGET_SECONDS,
            on_backoff=self.backoff_handler,
            on_giveup=self._request_given_up,
            jitter=self.backoff_jitter,
        )(func)

    def _request_given_up(self, details: t.Mapping[str, t.Any]) -> None:
        """Log what Meta answered to the call given up on (request_failed.line)."""
        exc = details.get("exception")
        response = getattr(exc, "response", None)
        error = throttle.error_of(response)
        self.logger.error(
            "%s",
            request_failed.line(
                stream=self.name,
                status=getattr(response, "status_code", None),
                error=error,
                endpoint_path=request_failed.endpoint(getattr(response, "url", None)),
                attempts=int(details.get("tries") or 0),
                seconds=float(details.get("elapsed") or 0.0),
            ),
        )

    def backoff_wait_generator(self) -> t.Generator[float, t.Any, None]:
        """Waits between tries of a failed request. backoff sends each failure in: a rate limit
        (throttle.THROTTLE_CODES, HTTP 429) waits minutes, at least what Meta's usage headers
        say; a passing error (5xx, codes 1 and 2) waits seconds, doubling up to 5 minutes."""
        max_retries = self.backoff_max_tries()
        failure = yield 0.0  # primed by backoff before the first try (value unused)
        attempt = 0
        while True:
            response = getattr(failure, "response", None)
            error = throttle.error_of(response)
            status = getattr(response, "status_code", None)
            throttled = throttle.is_throttle(error.get("code"), error.get("error_subcode"), status)
            headers = getattr(response, "headers", None)
            wait = throttle.retry_wait(attempt, throttled=throttled, headers=headers)
            self.logger.warning(
                "Retry %d/%d in %.0f s (%s): %s",
                attempt + 1,
                max_retries - 1,
                wait,
                "rate limited" if throttled else "passing error",
                failure,
            )
            attempt += 1
            failure = yield wait

    def _request(self, prepared_request: requests.PreparedRequest, context: Context | None) -> requests.Response:
        """Send a request; ask for a smaller page while Meta says it is too much data, and slow
        down while Meta's usage headers say a limit is close."""
        while True:
            try:
                response = super()._request(prepared_request, context)
            except RetriableAPIError as exc:
                if self._ask_for_less(prepared_request, exc.response):
                    continue
                raise
            self._page_answered()
            wait, why = throttle.pause_before_next_call(response.headers)
            if wait > 0:
                self.logger.warning("Meta usage is high (%s): waiting %.0f s before the next call", why, wait)
                time.sleep(wait)
            return response

    @property
    def page_limit(self) -> int:
        return int(self.__dict__.get("_page_limit") or self.page_size)

    def _page_answered(self) -> None:
        """A page Meta answered: after PAGE_GROW_AFTER in a row at a reduced size, ask for twice
        as many rows again (never more than page_size). A page that is still too much halves
        again (_ask_for_less), so one heavy stretch of rows costs a few extra calls, not the
        rest of the account at a tiny page."""
        limit = self.__dict__.get("_page_limit")
        if not limit or limit >= self.page_size:
            return
        answered = self.__dict__.get("_pages_answered", 0) + 1
        if answered < self.PAGE_GROW_AFTER:
            self.__dict__["_pages_answered"] = answered
            return
        bigger = min(self.page_size, limit * 2)
        self.__dict__["_page_limit"] = bigger
        self.__dict__["_pages_answered"] = 0
        self.logger.info("Meta answered %d pages of %d rows: asking for %d again for account %s", answered, limit, bigger, self.current_account_id)

    def _ask_for_less(self, prepared_request: requests.PreparedRequest, response: requests.Response | None) -> bool:
        """Halve the request's page size when Meta answered "reduce the amount of data"; False
        when that is not the answer or the page is already one row."""
        error = throttle.error_of(response)
        status = getattr(response, "status_code", None)
        if not throttle.wants_smaller_page(status, error.get("code"), error.get("message")):
            return False
        url = urlparse(prepared_request.url or "")
        query = dict(parse_qsl(url.query, keep_blank_values=True))
        try:
            limit = int(query.get("limit") or self.page_limit)
        except ValueError:
            return False
        if limit <= 1:
            return False
        smaller = max(1, limit // 2)
        query["limit"] = str(smaller)
        prepared_request.prepare_url(urlunparse(url._replace(query=urlencode(query))), None)
        self.__dict__["_page_limit"] = smaller
        self.__dict__["_pages_answered"] = 0
        self.logger.warning(
            "Meta asked for less data on %s (code 1: %s): pages of %d rows instead of %d for account %s",
            url.path,
            error.get("message"),
            smaller,
            limit,
            self.current_account_id,
        )
        return True

    def get_records(
        self,
        context: Context | None,
    ) -> t.Iterable[dict]:
        """Get records from the stream."""
        # Process accounts - either from account_ids or single account_id
        account_ids_str = self.config.get("account_ids", "")
        accounts_to_process = [aid.strip() for aid in account_ids_str.split(",") if aid.strip()] if account_ids_str else [self.config["account_id"]]
        
        # Remove duplicates while preserving order
        accounts_to_process = list(dict.fromkeys(accounts_to_process))
        
        self.logger.info("Processing accounts: %s", accounts_to_process)

        for account_id in accounts_to_process:
            self.logger.info("Starting to process account: %s", account_id)
            self._current_account_id = account_id
            self.__dict__.pop("_page_limit", None)  # each account starts from the full page size
            self.__dict__.pop("_pages_answered", None)
            
            # Get the current run_id
            current_run_id = self.run_id
            self.logger.info("Using run_id: %s", current_run_id)
            
            # Get records from parent class
            for record in super().get_records(context):
                # Create a new dict with run_id added
                record_with_run_id = dict(record)
                record_with_run_id["run_id"] = current_run_id
                yield record_with_run_id

class IncrementalFacebookStream(FacebookStream, metaclass=abc.ABCMeta):
    @property
    @abc.abstractmethod
    def filter_entity(self) -> str:
        """The entity to filter on."""

    def get_url_params(
        self,
        context: Context | None,
        next_page_token: t.Any | None,  # noqa: ANN401
    ) -> dict[str, t.Any]:
        """Return a dictionary of values to be used in URL parameterization.

        Args:
            context: The stream context.
            next_page_token: The next page index or value.

        Returns:
            A dictionary of URL query parameters.
        """
        params: dict = {"limit": self.page_limit}
        if next_page_token is not None:
            params["after"] = next_page_token
        if self.replication_key:
            params["sort"] = "asc"
            params["order_by"] = self.replication_key
            ts = pendulum.parse(self.get_starting_replication_key_value(context))  # type: ignore[arg-type]
            params["filtering"] = json.dumps(
                [
                    {
                        "field": f"{self.filter_entity}.{self.replication_key}",
                        "operator": "GREATER_THAN",
                        "value": int(ts.timestamp()),  # type: ignore[union-attr]
                    },
                ],
            )

        return params
