"""REST client handling, including ClariStream base class."""

from __future__ import annotations

import sys
import time
from abc import abstractmethod
from typing import TYPE_CHECKING, Any

from singer_sdk.authenticators import APIKeyAuthenticator
from singer_sdk.streams import RESTStream

if sys.version_info >= (3, 12):
    from typing import override
else:
    from typing_extensions import override

if TYPE_CHECKING:
    from collections.abc import Iterable

    import requests
    from singer_sdk.helpers.types import Context


class ClariStream(RESTStream):
    """Clari stream class."""

    records_jsonpath = "$[*]"

    @override
    @property
    def url_base(self) -> str:
        """Return the API URL root."""
        return "https://api.clari.com/v4"

    @override
    @property
    def authenticator(self) -> APIKeyAuthenticator:
        """Return a new authenticator object."""
        return APIKeyAuthenticator(
            key="apikey",
            value=self.config.get("api_key", ""),
            location="header",
        )

    @override
    def get_url_params(
        self,
        context: Context | None,
        next_page_token: Any | None,
    ) -> dict[str, Any]:
        """Return a dictionary of values to be used in URL parameterization."""
        return {}

    @override
    def parse_response(self, response: requests.Response) -> Iterable[dict]:
        """Parse the response and return an iterator of result records."""
        yield from []

    def _make_authenticated_request(
        self,
        method: str,
        url: str,
        params: dict | None = None,
        json_body: dict | None = None,
    ) -> requests.Response:
        """Make an authenticated request outside the pagination loop."""
        prepared = self.build_prepared_request(
            method=method,
            url=url,
            params=params or {},
            headers=self.http_headers,
            json=json_body,
        )
        return self._request(prepared, None)


class ClariExportStream(ClariStream):
    """Base class for Clari async export streams.

    Implements the POST → poll → GET pattern:
    1. POST to create an export job
    2. Poll GET /export/jobs/{jobId} until status is DONE
    3. GET /export/jobs/{jobId}/results
    """

    @property
    def export_poll_interval(self) -> int:
        """Seconds between poll attempts."""
        return int(self.config.get("export_poll_interval", 10))

    @property
    def export_poll_max_attempts(self) -> int:
        """Maximum number of poll attempts before giving up."""
        return int(self.config.get("export_poll_max_attempts", 120))

    @abstractmethod
    def get_export_body(self, context: Context | None) -> dict:
        """Return the POST body to create an export job."""

    @abstractmethod
    def parse_export_results(
        self, response: requests.Response, context: Context | None,
    ) -> Iterable[dict]:
        """Parse the export results response into records."""

    def get_records(self, context: Context | None) -> Iterable[dict]:
        """Execute the full async export lifecycle and yield records."""
        # 1. POST to create export job
        export_url = self.get_url(context)
        export_body = self.get_export_body(context)
        self.logger.info("Creating export job: POST %s", export_url)

        create_response = self._make_authenticated_request(
            method="POST",
            url=export_url,
            json_body=export_body,
        )
        job_data = create_response.json()
        job_id = job_data["jobId"]
        self.logger.info("Export job created: %s", job_id)

        # 2. Poll for completion
        poll_url = f"{self.url_base}/export/jobs/{job_id}"
        for attempt in range(1, self.export_poll_max_attempts + 1):
            poll_response = self._make_authenticated_request(
                method="GET",
                url=poll_url,
            )
            poll_data = poll_response.json()
            job = poll_data.get("job", poll_data)
            status = job.get("status", "UNKNOWN")
            self.logger.info(
                "Poll attempt %d/%d: status=%s",
                attempt,
                self.export_poll_max_attempts,
                status,
            )

            if status == "DONE":
                break
            if status in ("FAILED", "CANCELLED", "ABORTED"):
                msg = f"Export job {job_id} ended with status: {status}"
                raise RuntimeError(msg)

            time.sleep(self.export_poll_interval)
        else:
            msg = (
                f"Export job {job_id} did not complete after "
                f"{self.export_poll_max_attempts} attempts"
            )
            raise TimeoutError(msg)

        # 3. GET results
        results_url = f"{self.url_base}/export/jobs/{job_id}/results"
        self.logger.info("Fetching export results: GET %s", results_url)
        results_response = self._make_authenticated_request(
            method="GET",
            url=results_url,
        )

        yield from self.parse_export_results(results_response, context)
