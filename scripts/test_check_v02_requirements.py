import json
import unittest

from check_v02_requirements import verify
from report_v02_requirements import BRANCH, REPO, checked_jobs


class EvidenceTests(unittest.TestCase):
    def check(self, *events):
        verify(map(json.dumps, (dict(Package=p, Test=t, Action=a) for p, t, a in events)),
               {"M0.01": ("one", "TestVector")})

    def test_requires_both_named_test_and_package_success(self):
        test = ("one", "TestVector", "pass")
        package = ("one", None, "pass")
        self.check(test, package)
        for events in [(test,), (package,), (("two", "TestVector", "pass"), package),
                       (("one", "TestVector", "skip"), package), (test, ("one", None, "fail"))]:
            with self.assertRaises(ValueError):
                self.check(*events)

    def test_remote_job_must_match_head_attempt_and_required_steps(self):
        sha = "a" * 40
        run = dict(head_sha=sha, head_branch=BRANCH, head_repository={"full_name": REPO},
                   id=1, run_attempt=2, event="push", path=".github/workflows/ci.yml",
                   status="completed", conclusion="success")
        job = dict(run_id=1, run_attempt=2, head_sha=sha, name="Fast Go race",
                   steps=[dict(name="Race test", conclusion="success")],
                   html_url="job-url", conclusion="success")
        def check(jobs):
            return checked_jobs(run, jobs, sha, "ci.yml", {"Fast Go race"})

        self.assertEqual(check([job]), {"Fast Go race": "job-url"})
        for jobs in [[], [job, job], [dict(job, head_sha="b"*40)], [dict(job, run_attempt=1)],
                     [dict(job, steps=[dict(name="Race test", conclusion="skipped")])],
                     [dict(job, steps=[dict(name="Other", conclusion="success")])]]:
            with self.assertRaises(ValueError):
                check(jobs)
