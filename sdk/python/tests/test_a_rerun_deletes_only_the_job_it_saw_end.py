# SPDX-License-Identifier: Apache-2.0

"""A call with name= whose name a Failed or Cancelled job holds deletes that
job, then sends its own (remote/call.py _submit_over_an_ended). The delete
is sealed to the uid of the job whose end it read: when two runs of the same
script with the same name= go at once, the one that comes second finds the
name another run's live job's, and is refused as a name taken. That job
stays, and nothing is sent again.

Every job client takes that uid: the hub hands it to Kubernetes as the
DELETE's precondition, and the fake, this computer's client and zctl's take
it too (zctl deletes by name: it serves the tests that run a cluster's
zctl, never a rerun)."""

import inspect
import json
import pathlib
import unittest

from zenthros import errors
from zenthros.jobs import client as job_clients
from zenthros.jobs import local as _local  # noqa: F401 - registers LocalJobClient
from zenthros.jobs.fake import FakeJobClient
from zenthros.jobs.handle import FAILED, QUEUED, RUNNING
from zenthros.jobs.http import HTTPJobClient
from zenthros.jobs.spec import Job
from zenthros.remote import call

from support import FakeAPI

SAMPLES = pathlib.Path(__file__).resolve().parents[3] / "operator" / "pkg" / "api" / "testdata" / "wire" / "refusals.json"
JOB = "/v1/workspaces/risk/jobs/train"


class _Racing(FakeJobClient):
    """The job named "train" ended Failed. Once this run has read it, another
    run of the same script deletes it and sends its own."""

    def __init__(self):
        super().__init__()
        FakeJobClient.submit(self, Job(name="train"))
        self._jobs["train"].update(phase=FAILED, failed=True)
        self.ended = self._jobs["train"]["uid"]
        self.sent, self.deletes = 0, []

    def submit(self, job):
        self.sent += 1
        return super().submit(job)

    def job_object(self, job_id):
        seen = super().job_object(job_id)
        if self._jobs[job_id]["uid"] == self.ended:
            FakeJobClient.delete(self, job_id)
            FakeJobClient.submit(self, Job(name=job_id))
        return seen

    def delete(self, job_id, uid=None):
        self.deletes.append(uid)
        return super().delete(job_id, uid)


class RerunTest(unittest.TestCase):
    def test_the_delete_reaches_only_the_job_whose_end_it_read(self):
        client = _Racing()
        with self.assertRaises(errors.NameTaken):
            call._submit_over_an_ended(client, Job(name="train"))
        self.assertEqual(client.deletes, [client.ended], "the delete went without the uid it read")
        self.assertNotEqual(client._jobs["train"]["uid"], client.ended)
        self.assertIn(client._jobs["train"]["phase"], (QUEUED, RUNNING), "the other run's job was deleted")
        self.assertEqual(client.sent, 1, "sent again over another run's job")

    def test_through_the_hub_the_delete_carries_the_uid_as_its_precondition(self):
        recorded = {r["means"]: r for r in json.loads(SAMPLES.read_text())["refusals"]}
        api = FakeAPI()
        self.addCleanup(api.close)
        taken, other = recorded["name-taken"], recorded["another-incarnation"]
        api.routes[("POST", "/v1/workspaces/risk/jobs")] = (taken["code"], taken["body"].encode())
        api.routes[("GET", JOB)] = (200, {"metadata": {"name": "train", "uid": "uid-read"},
                                          "status": {"phase": FAILED}})
        api.routes[("DELETE", JOB)] = (other["code"], other["body"].encode())
        client = HTTPJobClient(api.url, "risk", "t", poll_seconds=0.01)
        with self.assertRaises(errors.NameTaken):
            call._submit_over_an_ended(client, Job(name="train"))
        deletes = [r for r in api.requests if r["method"] == "DELETE"]
        self.assertEqual([json.loads(r["body"]) for r in deletes],
                         [{"kind": "DeleteOptions", "apiVersion": "v1", "preconditions": {"uid": "uid-read"}}])
        self.assertEqual(len([r for r in api.requests if r["method"] == "POST"]), 1)

    def test_every_job_client_deletes_only_the_incarnation_it_is_given(self):
        def every(cls):
            for sub in cls.__subclasses__():
                yield sub
                yield from every(sub)

        found = {cls for cls in every(job_clients.JobClient) if cls.__module__.startswith("zenthros.")}
        self.assertGreaterEqual({cls.__name__ for cls in found},
                                {"HTTPJobClient", "ZctlJobClient", "FakeJobClient", "LocalJobClient"})
        for cls in sorted(found, key=lambda cls: cls.__name__):
            with self.subTest(client=cls.__name__):
                self.assertIn("uid", inspect.signature(cls.delete).parameters)


if __name__ == "__main__":
    unittest.main()
