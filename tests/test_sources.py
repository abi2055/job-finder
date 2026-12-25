import io
import os
import unittest
from unittest.mock import patch
from urllib.error import HTTPError

from job_notifier.http_client import FetchError, HttpClient, HttpResponse
from job_notifier.models import SourceResult
from job_notifier.normalizer import iter_normalized_jobs
from job_notifier.notification_preferences import _contains
from job_notifier.sources.himalayas import HimalayasSource
from job_notifier.sources.startupjobs import StartupJobsSource

import json
from datetime import datetime, timezone


class FakeClient:
    def __init__(self, *payloads):
        self.payloads = list(payloads)
        self.queries = []

    def get(self, url, *, headers=None, query=None):
        self.queries.append(dict(query or {}))
        return HttpResponse(url=url, status=200, headers={}, body=json.dumps(self.payloads.pop(0)))


def normalize(source_type, job, name="acme_ashby", url="https://api.ashbyhq.com/posting-api/job-board/acme"):
    result = SourceResult.from_response(
        source_name=name, source_type=source_type, url=url, status=200, content_type=None, payload={"jobs": [job]}
    )
    return iter_normalized_jobs(result, seen_at=datetime.now(timezone.utc))


class HttpClientTest(unittest.TestCase):
    def sent_auth(self, url, **kwargs):
        with patch.dict(os.environ, {"GITHUB_TOKEN": "gh"}), patch("job_notifier.http_client.urlopen") as urlopen:
            urlopen.side_effect = HTTPError(url, 404, "", {}, io.BytesIO(b""))
            with self.assertRaises(FetchError):
                HttpClient().get(url, **kwargs)
            return urlopen.call_args.args[0].get_header("Authorization")

    def test_github_token_only_goes_to_github(self):
        self.assertEqual(self.sent_auth("https://raw.githubusercontent.com/a/b"), "Bearer gh")
        self.assertIsNone(self.sent_auth("https://himalayas.app/jobs/api"))
        self.assertIsNone(self.sent_auth("https://raw.githubusercontent.com.evil.test/a"))

    def test_source_key_is_kept(self):
        auth = self.sent_auth("https://api.startup.jobs/v1/jobs", headers={"Authorization": "Bearer sj"})
        self.assertEqual(auth, "Bearer sj")

    def test_rate_limit_waits_and_timeout_becomes_fetch_error(self):
        limited = HTTPError("u", 429, "", {"Retry-After": "7"}, io.BytesIO(b""))
        with patch("job_notifier.http_client.urlopen", side_effect=[limited, TimeoutError(), TimeoutError()]), patch(
            "job_notifier.http_client.time.sleep"
        ) as sleep:
            with self.assertRaises(FetchError):
                HttpClient().get("https://example.com")
        self.assertEqual(sleep.call_args_list[0].args, (7.0,))


class PagingTest(unittest.TestCase):
    def test_himalayas_reads_pages_and_dedupes(self):
        client = FakeClient({"jobs": [{"guid": "a"}, {"guid": "b"}]}, {"jobs": [{"guid": "b"}, {"guid": "c"}]}, {"jobs": []})
        result = HimalayasSource({"name": "h", "q": "intern", "max_pages": 5}).fetch(client)
        self.assertEqual([job["guid"] for job in result.payload["jobs"]], ["a", "b", "c"])
        self.assertEqual([query.get("page") for query in client.queries], [None, "2", "3"])

    def test_startupjobs_follows_cursor_and_sends_filters(self):
        client = FakeClient(
            {"data": [{"id": 1}], "has_more": True, "next_cursor": 1}, {"data": [{"id": 2}], "has_more": False}
        )
        with patch.dict(os.environ, {"STARTUPJOBS_API_KEY": "sj"}):
            result = StartupJobsSource({"name": "s", "q": "intern", "country": "CA", "max_pages": 5}).fetch(client)
        self.assertEqual(len(result.payload["data"]), 2)
        self.assertEqual(client.queries[1], {"q": "intern", "country": "CA", "limit": "50", "starting_after": "1"})


class NormalizeTest(unittest.TestCase):
    def test_himalayas_job_has_link_date_and_location(self):
        raw = {
            "title": "Software Intern",
            "companyName": "Acme",
            "employmentType": "Intern",
            "locationRestrictions": [],
            "pubDate": 1798131004,
            "applicationLink": "https://himalayas.app/companies/acme/jobs/software-intern?utm_source=api",
        }
        [job] = normalize("himalayas", raw)
        self.assertEqual(job.job_url, raw["applicationLink"])
        self.assertEqual(job.locations, ["Worldwide"])
        self.assertEqual(job.employment_type, "Internship")
        self.assertIsNotNone(job.date_posted_at)

    def test_ashby_keeps_early_career_tech_only(self):
        raw = {"title": "Software Engineer Intern", "jobUrl": "https://jobs.ashbyhq.com/acme/1", "location": "Toronto"}
        [job] = normalize("ashby", raw)
        self.assertEqual((job.company_name, job.job_url), ("Acme", raw["jobUrl"]))
        for title in ("Software Engineer", "Software Engineer, Internal Tools", "Marketing Intern"):
            self.assertEqual(normalize("ashby", {**raw, "title": title}), [])


class ContainsTest(unittest.TestCase):
    def test_short_words_match_whole_words(self):
        for text, value in (("Retail", "AI"), ("Chrome", "HR"), ("Internal Tools", "Intern")):
            self.assertFalse(_contains(text, value), (text, value))
        for text, value in (("AI/ML Engineer", "AI"), ("Interns", "Intern"), ("Internships", "Internship")):
            self.assertTrue(_contains(text, value), (text, value))


if __name__ == "__main__":
    unittest.main()
