"""REST client handling, including GitHubStream base class."""

from __future__ import annotations

import email.utils
import random
import time
from typing import TYPE_CHECKING, Any, ClassVar, cast
from urllib.parse import parse_qs, urlparse

from dateutil.parser import parse
from nested_lookup import nested_lookup
from singer_sdk.exceptions import FatalAPIError, RetriableAPIError
from singer_sdk.helpers.jsonpath import extract_jsonpath
from singer_sdk.pagination import BaseAPIPaginator
from singer_sdk.streams import GraphQLStream, RESTStream

from tap_github.authenticator import GitHubTokenAuthenticator
from tap_github.urls import GITHUB_API_BASE_URL, api_base_url

if TYPE_CHECKING:
    from collections.abc import Iterable, Sequence
    from logging import Logger

    import requests
    from backoff.types import Details
    from singer_sdk.helpers.types import Context

EMPTY_REPO_ERROR_STATUS = 409


def _get_request_query_parameter(
    response: requests.Response,
    parameter: str,
) -> str | None:
    """Return a query parameter from the URL used for a response."""
    values = parse_qs(urlparse(response.request.url or "").query).get(parameter)
    if not values:
        return None

    # parse_qs interprets a literal "+" as a space. Restore it so timestamps
    # remain timezone-aware whether the URL contains "+" or "%2B".
    return values[0].replace(" ", "+")


class GitHubRestPaginator(BaseAPIPaginator[int | str | None]):
    """Paginator for GitHub REST API streams."""

    def __init__(
        self,
        *,
        max_results_limit: int | None,
        max_per_page: int,
        use_cursor_pagination: bool,
        replication_key: str | None,
        use_fake_since_parameter: bool,
        records_jsonpath: str,
    ) -> None:
        super().__init__(None)
        self._max_results_limit = max_results_limit
        self._max_per_page = max_per_page
        self._use_cursor_pagination = use_cursor_pagination
        self._replication_key = replication_key
        self._use_fake_since_parameter = use_fake_since_parameter
        self._records_jsonpath = records_jsonpath

    def has_more(self, response: requests.Response) -> bool:
        """Check if there are more pages."""
        if (
            self.current_value
            and self._max_results_limit
            and not self._use_cursor_pagination
            and (
                cast("int", self.current_value) * self._max_per_page
                >= self._max_results_limit
            )
        ):
            return False

        if "next" not in response.links:
            return False

        resp_json = response.json()
        results = (
            resp_json
            if isinstance(resp_json, list)
            else list(extract_jsonpath(self._records_jsonpath, input=resp_json))
        )

        if not results:
            return False

        if self._replication_key and self._use_fake_since_parameter:
            since = _get_request_query_parameter(response, "fake_since")
            direction = _get_request_query_parameter(response, "direction")

            replication_date = (
                results[-1][self._replication_key]
                if self._replication_key != "commit_timestamp"
                else results[-1]["commit"]["committer"]["date"]
            )
            if (
                since
                and direction == "desc"
                and (parse(replication_date) < parse(since))
            ):
                return False

        return True

    def get_next(self, response: requests.Response) -> int | str | None:
        """Get the next pagination token."""
        if self._use_cursor_pagination:
            parsed_url = urlparse(response.links["next"]["url"])
            captured_after_value_list = parse_qs(parsed_url.query).get("after")
            return captured_after_value_list[0] if captured_after_value_list else None

        parsed_url = urlparse(response.links["next"]["url"])
        captured_page_value_list = parse_qs(parsed_url.query).get("page")
        next_page_string = (
            captured_page_value_list[0] if captured_page_value_list else None
        )
        if next_page_string and next_page_string.isdigit():
            return int(next_page_string)

        current = self.current_value
        if isinstance(current, int):
            return current + 1
        return 2


class GitHubGraphQLPaginator(BaseAPIPaginator[dict[str, str] | None]):
    """Paginator for GitHub GraphQL API streams."""

    def __init__(
        self,
        *,
        cutoff_jsonpath: str | None = None,
        replication_key: str | None = None,
        records_are_ascending: bool = False,
        logger: Logger | None = None,
    ) -> None:
        super().__init__(None)
        self._cutoff_jsonpath = cutoff_jsonpath
        self._replication_key = replication_key
        self._records_are_ascending = records_are_ascending
        self._logger = logger

    def _reached_cutoff(
        self,
        response: requests.Response,
        response_json: dict[str, Any],
    ) -> bool:
        """Return whether the current page has reached the replication cutoff."""
        since = _get_request_query_parameter(response, "since")
        if not since or not self._cutoff_jsonpath or not self._replication_key:
            return False

        cutoff = parse(since)
        if self._logger:
            self._logger.debug("Cutoff: %s", cutoff)

        records = list(extract_jsonpath(self._cutoff_jsonpath, input=response_json))
        if not records:
            return False

        oldest_record = records[0] if self._records_are_ascending else records[-1]
        oldest = parse(oldest_record[self._replication_key])
        if oldest >= cutoff:
            return False

        if self._logger:
            self._logger.info("Early exit: oldest=%s, cutoff=%s", oldest, cutoff)
        return True

    def get_next(self, response: requests.Response) -> dict[str, str] | None:
        """Get the next pagination token."""
        resp_json = response.json()
        if self._reached_cutoff(response, resp_json):
            return None

        next_page_results = nested_lookup(
            key="hasNextPage_",
            document=resp_json,
            wild=True,
            with_keys=True,
        )
        has_next_page_indices: list[int] = []
        for key, value in next_page_results.items():
            if any(value):
                pagination_index = int(str(key).split("_")[1])
                has_next_page_indices.append(pagination_index)

        if not has_next_page_indices:
            return None

        max_pagination_index = max(has_next_page_indices)
        next_page_cursors: dict[str, str] = {}
        for key, value in (self.current_value or {}).items():
            pagination_index = int(str(key).split("_")[1])
            if pagination_index < max_pagination_index:
                next_page_cursors[key] = value

        next_page_end_cursor_results = nested_lookup(
            key=f"endCursor_{max_pagination_index}",
            document=resp_json,
        )
        next_page_key = f"nextPageCursor_{max_pagination_index}"
        next_page_cursor = next(
            cursor for cursor in next_page_end_cursor_results if cursor is not None
        )
        next_page_cursors[next_page_key] = next_page_cursor

        return next_page_cursors


class GitHubRestStream(RESTStream):
    """GitHub Rest stream class."""

    MAX_PER_PAGE = 100  # GitHub's limit is 100.
    MAX_RESULTS_LIMIT: int | None = None
    DEFAULT_API_BASE_URL = GITHUB_API_BASE_URL
    LOG_REQUEST_METRIC_URLS = True

    # GitHub is missing the "since" parameter on a few endpoints
    # set this parameter to True if your stream needs to navigate data in descending order  # noqa: E501
    # and try to exit early on its own.
    # This only has effect on streams whose `replication_key` is `updated_at`.
    use_fake_since_parameter = False

    # Set to True to use cursor-based pagination instead of page-based pagination
    use_cursor_pagination = False

    _authenticator: GitHubTokenAuthenticator | None = None

    @property
    def authenticator(self) -> GitHubTokenAuthenticator:
        if self._authenticator is None:
            self._authenticator = GitHubTokenAuthenticator.from_stream(self)
        return self._authenticator

    @property
    def url_base(self) -> str:
        return api_base_url(self.config, self.DEFAULT_API_BASE_URL)

    @property
    def _website_url(self) -> str:
        base_url = api_base_url(self.config, self.DEFAULT_API_BASE_URL)
        if base_url.endswith("/api/v3"):
            return base_url.removesuffix("/api/v3")
        return base_url.replace("api.", "")

    primary_keys: Sequence[str] = ("id",)
    replication_key: str | None = None
    tolerated_http_errors: ClassVar[list[int]] = []

    @property
    def http_headers(self) -> dict[str, str]:
        """Return the http headers needed."""
        headers = {"Accept": "application/vnd.github.v3+json"}
        headers["User-Agent"] = cast("str", self.config.get("user_agent", "tap-github"))
        return headers

    def get_records(self, context: Context | None) -> Iterable[dict[str, Any]]:
        """
        Override parent method to set organization-specific authentication
        before fetching records.
        """
        # Set organization-specific authentication before fetching records
        if context is not None and "org" in context:
            self.authenticator.set_organization(context["org"])

        yield from super().get_records(context)

    def get_new_paginator(self) -> BaseAPIPaginator | None:
        """Get a new paginator for this stream."""
        replication_key = self.replication_key
        if not isinstance(replication_key, str):
            replication_key = None

        return GitHubRestPaginator(
            max_results_limit=self.MAX_RESULTS_LIMIT,
            max_per_page=self.MAX_PER_PAGE,
            use_cursor_pagination=self.use_cursor_pagination,
            replication_key=replication_key,
            use_fake_since_parameter=self.use_fake_since_parameter,
            records_jsonpath=self.records_jsonpath,
        )

    def get_url_params(
        self,
        context: Context | None,
        next_page_token: Any | None,  # noqa: ANN401
    ) -> dict[str, Any]:
        """Return a dictionary of values to be used in URL parameterization."""
        params: dict = {"per_page": self.MAX_PER_PAGE}
        if next_page_token:
            if self.use_cursor_pagination:
                params["after"] = next_page_token
            else:
                params["page"] = next_page_token

        if self.replication_key == "updated_at":
            params["sort"] = "updated"
            params["direction"] = "desc" if self.use_fake_since_parameter else "asc"

        # Unfortunately the /starred, /stargazers (starred_at) and /events (created_at) endpoints do not support  # noqa: E501
        # the "since" parameter out of the box. But we use a workaround in the paginator.  # noqa: E501
        elif self.replication_key in ["starred_at", "created_at"]:
            params["sort"] = "created"
            params["direction"] = "desc"

        # Warning: /commits endpoint accept "since" but results are ordered by descending commit_timestamp  # noqa: E501
        elif self.replication_key == "commit_timestamp":
            params["direction"] = "desc"

        elif self.replication_key:
            self.logger.warning(
                f"The replication key '{self.replication_key}' is not fully supported by this client yet."  # noqa: E501
            )

        since = self.get_starting_timestamp(context)
        since_key = "since" if not self.use_fake_since_parameter else "fake_since"
        if self.replication_key and since:
            params[since_key] = since.isoformat(sep="T")
            # Leverage conditional requests to save API quotas
            # https://github.community/t/how-does-if-modified-since-work/139627
            self.http_headers["If-modified-since"] = email.utils.format_datetime(since)
        return params

    def validate_response(self, response: requests.Response) -> None:
        """Validate HTTP response.

        In case an error is tolerated, continue without raising it.

        In case an error is deemed transient and can be safely retried, then this
        method should raise an :class:`singer_sdk.exceptions.RetriableAPIError`.

        Args:
            response: A `requests.Response`_ object.

        Raises:
            FatalAPIError: If the request is not retriable.
            RetriableAPIError: If the request is retriable.

        .. _requests.Response:
            https://docs.python-requests.org/en/latest/api/#requests.Response
        """
        full_path = urlparse(response.url).path
        if response.status_code in (
            [
                *self.tolerated_http_errors,
                EMPTY_REPO_ERROR_STATUS,
            ]
        ):
            msg = (
                f"{response.status_code} Tolerated Status Code "
                f"(Reason: {response.reason}) for path: {full_path}"
            )
            self.logger.info(msg)
            return

        github_request_id = response.headers.get("X-GitHub-Request-Id")

        if 400 <= response.status_code < 500:
            msg = (
                f"{response.status_code} Client Error: "
                f"{response.content!s} (Reason: {response.reason}) "
                f"for path: {full_path} "
                f"[GitHub-Request-Id: {github_request_id}]"
            )
            # Retry on rate limiting
            if (
                response.status_code == 403
                and "rate limit exceeded" in str(response.content).lower()
            ):
                # Update token
                self.authenticator.get_next_auth_token()
                # Raise an error to force a retry with the new token.
                raise RetriableAPIError(msg, response)

            # Retry on secondary rate limit
            if (
                response.status_code == 403
                and "secondary rate limit" in str(response.content).lower()
            ):
                # Wait about a minute and retry
                time.sleep(60 + 30 * random.random())
                raise RetriableAPIError(msg, response)

            # The GitHub API randomly returns 401 Unauthorized errors, so we try again.
            if (
                response.status_code == 401
                # if the token is invalid, we are also told about it
                and "bad credentials" not in str(response.content).lower()
            ):
                raise RetriableAPIError(msg, response)

            # The GitHub API can return transient 404 errors, e.g. due to
            # replication lag or temporary unavailability. Retry these.
            if response.status_code == 404:
                raise RetriableAPIError(msg, response)

            # all other errors are fatal
            raise FatalAPIError(msg)

        elif 500 <= response.status_code < 600:
            msg = (
                f"{response.status_code} Server Error: "
                f"{response.content!s} (Reason: {response.reason}) "
                f"for path: {full_path} "
                f"[GitHub-Request-Id: {github_request_id}]"
            )
            raise RetriableAPIError(msg, response)

    def parse_response(self, response: requests.Response) -> Iterable[dict]:
        """Parse the response and return an iterator of result rows."""
        # TODO - Split into handle_reponse and parse_response.
        if response.status_code in (
            [
                *self.tolerated_http_errors,
                EMPTY_REPO_ERROR_STATUS,
            ]
        ):
            return

        # Update token rate limit info and loop through tokens if needed.
        self.authenticator.update_rate_limit(response.headers)

        resp_json = response.json()

        # Handle different response structures
        if isinstance(resp_json, list):
            # Direct array response
            results = resp_json
        else:
            # Use records_jsonpath to extract records
            results = list(extract_jsonpath(self.records_jsonpath, input=resp_json))

            # Fallback: if no records found via jsonpath, treat the whole response as a
            # single record
            if not results:
                results = [resp_json]

        yield from results

    def post_process(self, row: dict, context: Context | None = None) -> dict:
        """Add `repo_id` by default to all streams."""
        if context is not None and "repo_id" in context:
            row["repo_id"] = context["repo_id"]
        return row

    def backoff_handler(self, details: Details) -> None:
        """Handle retriable error by swapping auth token."""
        self.logger.info("Retrying request with different token")
        # backoff now passes the exception directly in `details`, so we no
        # longer need to rely on frame introspection to retrieve it.
        # See https://github.com/litl/backoff/issues/158.
        exc = details.get("exception")
        if (
            isinstance(exc, RetriableAPIError)
            and exc.response is not None
            and exc.response.status_code == 403
            and "rate limit exceeded" in str(exc.response.content)
        ):
            # we hit a rate limit, rotate token
            prepared_request = details["args"][0]
            self.authenticator.get_next_auth_token()
            prepared_request.headers.update(self.authenticator.auth_headers or {})

    def backoff_max_tries(self) -> int:
        """Return the maximum number of retry attempts."""
        return self.config["backoff_max_tries"]

    def calculate_sync_cost(
        self,
        request: requests.PreparedRequest,
        response: requests.Response,
        context: Context | None,
    ) -> dict[str, int]:
        """Return the cost of the last REST API call."""
        return {"rest": 1, "graphql": 0, "search": 0}


class GitHubDiffStream(GitHubRestStream):
    """Base class for GitHub diff streams."""

    # Known Github API errors for diff requests
    tolerated_http_errors: ClassVar[list[int]] = [404, 406, 422, 500, 502, 504]

    @property
    def http_headers(self) -> dict:
        """Return the http headers needed for diff requests."""
        headers = super().http_headers
        headers["Accept"] = "application/vnd.github.v3.diff"
        return headers

    def parse_response(self, response: requests.Response) -> Iterable[dict]:
        """Parse the response to yield the diff text instead of an object
        and prevent buffer overflow."""
        if response.status_code != 200:
            contents = response.json()
            self.logger.info(
                "Skipping %s due to %d error: %s",
                self.name.replace("_", " "),
                response.status_code,
                contents["message"],
            )
            yield {
                "success": False,
                "error_message": contents["message"],
            }
            return

        if content_length_str := response.headers.get("Content-Length"):
            content_length = int(content_length_str)
            max_size = 41_943_040  # 40 MiB
            if content_length > max_size:
                self.logger.info(
                    "Skipping %s. The diff size (%.2f MiB) exceeded the maximum"
                    " size limit of 40 MiB.",
                    self.name.replace("_", " "),
                    content_length / 1024 / 1024,
                )
                yield {
                    "success": False,
                    "error_message": "Diff exceeded the maximum size limit of 40 MiB.",
                }
                return

        yield {"diff": response.text, "success": True}


class GitHubGraphqlStream(GraphQLStream, GitHubRestStream):
    """GitHub Graphql stream class."""

    pagination_cutoff_jsonpath: str | None = None
    pagination_records_are_ascending = False

    @property
    def url_base(self) -> str:
        base_url = api_base_url(self.config, self.DEFAULT_API_BASE_URL)
        if base_url.endswith("/api/v3"):
            base_url = base_url.removesuffix("/v3")
        return f"{base_url}/graphql"

    # the jsonpath under which to fetch the list of records from the graphql response
    query_jsonpath: str = "$.data"

    def parse_response(self, response: requests.Response) -> Iterable[dict]:
        """Parse the response and return an iterator of result rows.

        Args:
            response: A raw `requests.Response`_ object.

        Yields:
            One item for every item found in the response.

        .. _requests.Response:
            https://docs.python-requests.org/en/latest/api/#requests.Response
        """
        resp_json = response.json()
        for record in extract_jsonpath(self.query_jsonpath, input=resp_json):
            if record is not None:
                yield record

    def get_new_paginator(self) -> BaseAPIPaginator | None:
        """Get a new paginator for this stream."""
        replication_key = self.replication_key
        if not isinstance(replication_key, str):
            replication_key = None

        return GitHubGraphQLPaginator(
            cutoff_jsonpath=self.pagination_cutoff_jsonpath,
            replication_key=replication_key,
            records_are_ascending=self.pagination_records_are_ascending,
            logger=self.logger,
        )

    def get_url_params(
        self,
        context: Context | None,
        next_page_token: Any | None,  # noqa: ANN401
    ) -> dict[str, Any]:
        """Return a dictionary of values to be used in URL parameterization."""
        params = dict(context) if context else {}
        params["per_page"] = self.MAX_PER_PAGE
        if next_page_token:
            params.update(next_page_token)

        since = self.get_starting_timestamp(context)
        if self.replication_key and since:
            params["since"] = since.isoformat(sep="T")

        return params

    def calculate_sync_cost(
        self,
        request: requests.PreparedRequest,
        response: requests.Response,
        context: Context | None,
    ) -> dict[str, int]:
        """Return the cost of the last graphql API call."""
        costgen = extract_jsonpath("$.data.rateLimit.cost", input=response.json())
        # calculate_sync_cost is called before the main response parsing.
        # In some cases, the tap crashes here before we have been able to
        # properly analyze where the error comes from, so we ignore these
        # costs to allow figuring out what happened downstream, by setting
        # them to 0.
        cost = next(costgen, 0)
        return {"rest": 0, "graphql": int(cost), "search": 0}

    def validate_response(self, response: requests.Response) -> None:
        """Validate HTTP response.

        The graphql spec is a bit confusing around response codes
        (https://github.com/graphql/graphql-over-http/blob/main/spec/GraphQLOverHTTP.md#response)
        Github's API is a bit of a free adaptation of standards, so we
        choose fail immediately on error here, so that something is logged
        at the very minimum.

        Args:
            response: A `requests.Response`_ object.

        Raises:
            FatalAPIError: If the request is not retriable.
            RetriableAPIError: If the request is retriable.
        """
        super().validate_response(response)
        rj = response.json()
        if "errors" in rj:
            msg = rj["errors"]
            if any(e.get("message") == "timedout" for e in msg if isinstance(e, dict)):
                raise RetriableAPIError(f"Graphql error: {msg}", response)
            # If partial data is present (partial success), log errors and continue.
            # This handles e.g. FORBIDDEN errors on individual nodes in a paginated
            # result where other nodes are accessible.
            if rj.get("data") is not None:
                self.logger.warning("Graphql partial errors (ignored): %s", msg)
                return
            raise FatalAPIError(f"Graphql error: {msg}", response)
