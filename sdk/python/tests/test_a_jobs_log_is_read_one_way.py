# SPDX-License-Identifier: Apache-2.0

"""The end of a job's log is read one way (savedlogs.end_of_log), by
call.logs() and zenthros.get(name).logs() as by the agent's tool and
`zenthros logs`: from its machine; once the machine has it no more, from
what was saved, its logs= bucket's, else the copy its runner left among the
call's outputs. With nothing saved the machine's answer is raised; a store
that refuses to be read raises its own refusal, never "the log is gone"."""

import os
import shutil
import tempfile
import unittest
from unittest import mock

from zenthros import errors, tools
from zenthros.core.storage import MemoryBlobStore
from zenthros.jobs.handle import JobHandle
from zenthros.remote import options
from zenthros.remote.callformat import OUTPUT_LOG

OUTPUT = "s3://calls/zenthros/risk/train-1"


class _GoneMachine:
    transport = "zenthros-api"
    store = ""

    def logs(self, job_id, tail=None):
        raise errors.LogGone(f"the machine of {job_id} no longer keeps its log")

    def job_object(self, job_id):
        return {"metadata": {"name": job_id, "uid": "u-1"},
                "spec": {"workload": {"template": {"artifacts": {"output": OUTPUT}}}}}


class _Refusing(MemoryBlobStore):
    def get(self, uri):
        raise errors.Refused(f"store GET {uri}: 403 Forbidden")


class OneWayTest(unittest.TestCase):
    def setUp(self):
        # Never the person's zenconfig: settings() reads it.
        folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, folder, True)
        path = os.path.join(folder, "config")
        with open(path, "w") as fh:
            fh.write("{}")
        patched = mock.patch.dict(os.environ, {"ZENTHROS_CONFIG": path})
        patched.start()
        self.addCleanup(patched.stop)
        self.client = _GoneMachine()

    def read_both(self, store):
        with options.configure(blob_store=store, client=self.client):
            yield lambda: tools._log_text(self.client, "train-1", 10)
            yield lambda: JobHandle("train-1", self.client).logs(tail=10)

    def test_call_logs_reads_what_the_tool_reads(self):
        store = MemoryBlobStore()
        store.put(f"{OUTPUT}/{OUTPUT_LOG}", b"epoch 1\nepoch 2\n")
        for read in self.read_both(store):
            self.assertEqual(read(), "epoch 1\nepoch 2\n")

    def test_with_nothing_saved_the_machines_answer_is_raised(self):
        for read in self.read_both(MemoryBlobStore()):
            with self.assertRaises(errors.LogGone):
                read()

    def test_a_store_that_refuses_says_so_not_that_the_log_is_gone(self):
        for read in self.read_both(_Refusing()):
            with self.assertRaisesRegex(errors.Refused, "403 Forbidden"):
                read()


if __name__ == "__main__":
    unittest.main()
