from __future__ import annotations

from job_notifier.http_client import HttpClient
from job_notifier.models import SourceResult
from job_notifier.sources.base import JobSource

BROWSE_URL = "https://himalayas.app/jobs/api"
SEARCH_URL = "https://himalayas.app/jobs/api/search"
SEARCH_PARAMS = (
    "q",
    "country",
    "worldwide",
    "seniority",
    "employment_type",
    "company",
    "timezone",
    "sort",
)


class HimalayasSource(JobSource):
    """Fetches remote jobs from the public Himalayas API (no key needed).

    Any search parameter in the config switches from the browse feed to search.
    Search returns 20 jobs a page; `max_pages` (default 1) sets how many to read.
    """

    source_type = "himalayas"

    def fetch(self, client: HttpClient) -> SourceResult:
        params = {key: str(self.config[key]) for key in SEARCH_PARAMS if key in self.config}
        url = SEARCH_URL if params else BROWSE_URL
        max_pages = int(self.config.get("max_pages", 1)) if params else 1

        jobs: dict[str, dict] = {}
        for page in range(1, max_pages + 1):
            query = {"limit": "20", **params}
            if page > 1:
                query["page"] = str(page)
            response = client.get(url, query=query)
            payload = response.json()
            page_jobs = payload.get("jobs") or []
            # Results can shift between pages, so dedupe. A short page is not the end.
            for job in page_jobs:
                jobs.setdefault(str(job.get("guid") or job.get("applicationLink")), job)
            if not page_jobs:
                break

        return SourceResult.from_response(
            source_name=self.name,
            source_type=self.source_type,
            url=response.url,
            status=response.status,
            content_type=response.headers.get("Content-Type"),
            payload={**payload, "jobs": list(jobs.values())},
        )
