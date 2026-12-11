# SPDX-License-Identifier: Apache-2.0

"""The refusals zenthros-api answers ↔ what the SDK's HTTP client takes them for.

operator/pkg/jobcli/testdata/wire.json ("refusals") says, for each meaning,
its HTTP status, the Status reason that tells it from another refusal of
that status, and whether it is final (raised at once, never sent again) or
transient (asked again: hub_away_retry). operator/pkg/api/testdata/wire/
refusals.json holds each refusal as the API writes it, with its meaning; the
Go side holds the hub to the table (pkg/api TestThe404sTheAPIAnswers). This
holds the SDK to the same table: each recorded refusal is taken for its
meaning, by a read and by a create alike; a final one is never a
TransientError and goes once; the transient one, the hub restarting, is
waited out, Retry-After first, about two minutes in all.

Three 409s are told apart by their reason only: a name another job holds
(NameTaken), a Workspace that keeps its most jobs (WorkspaceFull: no job was
made, so never "it may have been created"), and a Conflict (the job's machine
away, another incarnation of the job by that name).
"""

import json
import pathlib
import unittest
from unittest import mock

from zenthros import errors
from zenthros.jobs import http
from zenthros.jobs import spec as S
from zenthros.jobs.http import HTTPJobClient

from support import FakeAPI

OPERATOR = pathlib.Path(__file__).resolve().parents[3] / "operator"
SAMPLES = OPERATOR / "pkg" / "api" / "testdata" / "wire" / "refusals.json"
TABLE = OPERATOR / "pkg" / "jobcli" / "testdata" / "wire.json"

MEANS = {"job-absent": errors.JobNotFound, "not-found": errors.NotFound, "too-large": errors.ValidationError,
         "workspace-full": errors.WorkspaceFull, "other-wire": errors.WireMismatch, "code-absent": errors.CodeAbsent,
         "log-gone": errors.LogGone, "machine-away": errors.Conflict, "hub-away": errors.TransientError,
         "name-taken": errors.NameTaken, "another-incarnation": errors.Conflict,
         "not-allowed": errors.WorkspaceForbidden}

JOB = "/v1/workspaces/risk/jobs/train"
JOBS = "/v1/workspaces/risk/jobs"


def _table():
    return {means: row for means, row in json.loads(TABLE.read_text())["refusals"].items() if not means.startswith("_")}


def _job():
    return S.Job(name="train", spec=S.Spec(workload=S.Workload(kind="Job", template=S.Template(
        entrypoint="echo hi", image="python:3.13"))))


class APIRefusalsTest(unittest.TestCase):
    def setUp(self):
        self.refusals = json.loads(SAMPLES.read_text())["refusals"]
        self.table = _table()
        self.api = FakeAPI()
        self.addCleanup(self.api.close)
        self.client = HTTPJobClient(self.api.url, "risk", "t", poll_seconds=0.01)

    def _answer(self, method, path, refusal):
        said = {"Retry-After": refusal["retryAfter"]} if refusal.get("retryAfter") else {}
        self.api.routes[(method, path)] = (refusal["code"], refusal["body"].encode(), said)
        del self.api.requests[:]

    def _sent(self, method):
        return len([r for r in self.api.requests if r["method"] == method])

    def test_the_table_and_the_recorded_refusals_say_the_same_meanings(self):
        self.assertEqual(set(self.table), set(MEANS))
        self.assertEqual({r["means"] for r in self.refusals}, set(MEANS))
        for refusal in self.refusals:
            row = self.table[refusal["means"]]
            with self.subTest(case=refusal["case"]):
                self.assertEqual(refusal["code"], row["status"])
                if "reason" in row:
                    # The SDK reads the reason that tells it apart from the body.
                    self.assertEqual(http.said(refusal["body"].encode()).reason, row["reason"])
                self.assertEqual(row["final"], refusal["means"] != "hub-away")

    def test_each_refusal_of_a_read_is_taken_for_what_it_means(self):
        waits = []
        for refusal in self.refusals:
            self._answer("GET", JOB, refusal)
            del waits[:]
            with self.subTest(case=refusal["case"]), mock.patch.object(http, "_sleep", waits.append):
                with self.assertRaises(errors.ZenthrosError) as caught:
                    self.client.job_status("train")
                self.assertIs(type(caught.exception), MEANS[refusal["means"]])
                if not self.table[refusal["means"]]["final"]:
                    # Waited out, the first wait the one the hub said, about
                    # two minutes in all and never more.
                    self.assertEqual(waits[0], float(refusal["retryAfter"]))
                    self.assertLessEqual(sum(waits), sum(http.HUB_AWAY_WAITS))
                    self.assertGreater(sum(waits), sum(http.HUB_AWAY_WAITS) - max(http.HUB_AWAY_WAITS))
                    self.assertIn("the hub is restarting", str(caught.exception))
                    continue
                self.assertNotIsInstance(caught.exception, errors.TransientError)
                self.assertEqual((waits, self._sent("GET")), ([], 1), "a final refusal is asked once")
                said = {"workspace-full": "delete finished ones", "other-wire": "install", "log-gone": "logs=",
                        "machine-away": "machine is not connected"}.get(refusal["means"])
                if said:
                    self.assertIn(said, str(caught.exception))

    def test_each_refusal_of_a_create_is_said_once_for_what_it_means(self):
        waits = []
        for refusal in self.refusals:
            self._answer("POST", JOBS, refusal)
            # Read back after a lost answer: not this submission's job.
            self.api.routes[("GET", JOB)] = (200, {"metadata": {"name": "train", "annotations": {http.SUBMISSION: "x"}}})
            del waits[:]
            with self.subTest(case=refusal["case"]), mock.patch.object(http, "_sleep", waits.append), \
                    mock.patch.object(http.logger, "warning") as warned:
                with self.assertRaises(errors.ZenthrosError) as caught:
                    self.client.submit(_job())
                if not self.table[refusal["means"]]["final"]:
                    self.assertIsInstance(caught.exception, errors.TransientError)
                    self.assertGreater(self._sent("POST"), 1)
                    continue
                self.assertIs(type(caught.exception), MEANS[refusal["means"]])
                self.assertEqual((self._sent("POST"), waits), (1, []), "a final refusal of a create is sent once")
                self.assertNotIn("may have been created", str(caught.exception))
                warned.assert_not_called()

    def test_a_full_workspace_is_said_at_once_and_never_as_maybe_created(self):
        full = next(r for r in self.refusals if r["means"] == "workspace-full")
        self._answer("POST", JOBS, full)
        slept = []
        with mock.patch.object(http, "_sleep", slept.append), self.assertRaises(errors.WorkspaceFull) as caught:
            self.client.submit(_job())
        self.assertEqual((self._sent("POST"), slept), (1, []))
        self.assertNotIsInstance(caught.exception, (errors.Conflict, errors.TransientError))
        self.assertIn("delete finished ones", str(caught.exception))
        self.assertNotIn("may have been created", str(caught.exception))


if __name__ == "__main__":
    unittest.main()
