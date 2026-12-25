from __future__ import annotations

import os

from job_notifier.http_client import FetchError, HttpClient
from job_notifier.models import SourceResult
from job_notifier.sources.base import JobSource

MAX_PAGE_SIZE = 50
SEARCH_PARAMS = ("q", "role", "employment_type", "workplace_type", "country")


class StartupJobsSource(JobSource):
    """Fetches startup jobs from startup.jobs API.

    Requires: STARTUPJOBS_API_KEY environment variable
    Get a free API key at: https://startup.jobs/account/api_keys

    The API silently ignores parameters it doesn't know, allows at most 50 jobs a
    page and 20 requests a minute. `max_pages` (default 1) sets how many to read.
    """
    source_type = "startupjobs"

    def fetch(self, client: HttpClient) -> SourceResult:
        api_key = os.getenv("STARTUPJOBS_API_KEY")
        if not api_key:
            raise FetchError(
                "STARTUPJOBS_API_KEY environment variable not set. "
                "Get a free API key at https://startup.jobs/account/api_keys"
            )

        url = "https://api.startup.jobs/v1/jobs"

        params = {key: str(self.config[key]) for key in SEARCH_PARAMS if key in self.config}
        params["limit"] = str(min(int(self.config.get("limit", MAX_PAGE_SIZE)), MAX_PAGE_SIZE))
        headers = {"Authorization": f"Bearer {api_key}"}

        jobs: list[dict] = []
        for _ in range(int(self.config.get("max_pages", 1))):
            response = client.get(url, headers=headers, query=params)
            payload = response.json()
            jobs.extend(payload.get("data") or [])
            if not payload.get("has_more") or not payload.get("next_cursor"):
                break
            params["starting_after"] = str(payload["next_cursor"])

        return SourceResult.from_response(
            source_name=self.name,
            source_type=self.source_type,
            url=response.url,
            status=response.status,
            content_type=response.headers.get("Content-Type"),
            payload={**payload, "data": jobs},
        )
