# SPDX-License-Identifier: Apache-2.0

"""result() gives a function's value as soon as the hub holds its results
saved (the hub's ZenthrosJob.ResultsSaved), before its process exits: the
job's end added ~60 ms to every call, and a function that left a thread
running never gave its value. That thread is said on the job and at the
session's next call."""

import io
import json
import os
import tempfile
import threading
import time
import unittest
from dataclasses import replace
from pathlib import Path
from unittest import mock

from zenthros import cli
from zenthros.core.storage import MemoryBlobStore
from zenthros.jobs.client import JobClient
from zenthros.jobs.handle import RUNNING, SUCCEEDED, JobStatus
from zenthros.remote import ending, runner
from zenthros.remote.call import RemoteCall
from zenthros.remote.callformat import THREADS_REPORT

from test_remote import ExecutingClient, call, double

TABLE = Path(__file__).parents[3] / "operator/api/v1/testdata/results-saved.json"
THREAD = {"type": ending.THREADS_LEFT, "status": "True", "reason": "FunctionReturned",
          "message": "1 thread left: mandar_metricas"}


class StillRunning(ExecutingClient):
    """The machine ran the call and the hub holds its results (generation
    is the run they are of, done whether they are), but its process has not
    exited: the job stays Running for ENDS_AFTER asks, then ends."""

    poll_seconds = 0.001
    ENDS_AFTER = 30

    def __init__(self, store, done=True, generation=1, threads=False):
        super().__init__(store)
        self.done, self.generation, self.threads = done, generation, threads
        self.asks = 0

    def wait(self, job_id, timeout=None, on_reschedule=None, cancel_on_timeout=False, on_status=None, until=None):
        if job_id not in self.exit_codes:
            ExecutingClient.wait(self, job_id)
            job = self._jobs[job_id]
            job["phase"], job["lease"] = RUNNING, {"backendID": "vm-1", "generation": 1}
            for result in job["results"]:
                result["generation"] = self.generation
                if not self.done:
                    result.pop("done", None)
            if self.threads:
                job["conditions"] = [dict(THREAD)]
        return JobClient.wait(self, job_id, timeout=timeout, on_status=on_status, until=until)

    def _status_since(self, job_id, seen, wait):
        self.asks += 1
        if self.asks >= self.ENDS_AFTER:
            self._jobs[job_id]["phase"] = SUCCEEDED
        return replace(self.job_status(job_id), job=self.job_object(job_id)), None


class SavedAsTheHubSaysIt(unittest.TestCase):
    def test_the_table_the_hub_reads(self):
        for case in json.loads(TABLE.read_text())["cases"]:
            made = RemoteCall("zr-x", "s3://b/r", handle=mock.Mock(followed=None, last=None), client=object(),
                              blob_store=None)
            made._result_uris = lambda uris=case["uris"]: uris
            lease = {"generation": case["generation"]} if case["generation"] else {}
            status = JobStatus(phase=RUNNING, job={"status": {"lease": lease, "results": case["results"]}})
            self.assertEqual(made._saved(status), case["saved"], case["name"])


class ComesBeforeTheEnd(unittest.TestCase):
    def setUp(self):
        home = tempfile.TemporaryDirectory()
        self.addCleanup(home.cleanup)
        env = mock.patch.dict(os.environ, {"ZENTHROS_CONFIG": f"{home.name}/config"})
        env.start()
        self.addCleanup(env.stop)
        os.environ.pop("ZENTHROS_JOB_ID", None)

    def run_until_result(self, client):
        handle, client, _ = call(double, 21, store=client.store, client=client)
        return handle, handle.result(stream_logs=False)

    def test_a_value_comes_once_its_result_is_saved(self):
        client = StillRunning(MemoryBlobStore())
        handle, value = self.run_until_result(client)
        self.assertEqual(value, 42)
        self.assertEqual(client._jobs[handle.name]["phase"], RUNNING, "it waited for the job's end")
        self.assertLess(client.asks, StillRunning.ENDS_AFTER)

    def test_files_left_to_save_wait_for_the_end(self):
        # Its agent saves its outputs folder once the job ended: before
        # then, they are not where the value says.
        client = StillRunning(MemoryBlobStore(), done=False)
        handle, value = self.run_until_result(client)
        self.assertEqual(value, 42)
        self.assertEqual(client._jobs[handle.name]["phase"], SUCCEEDED)

    def test_a_result_of_another_run_waits_for_the_end(self):
        client = StillRunning(MemoryBlobStore(), generation=2)
        handle, value = self.run_until_result(client)
        self.assertEqual(value, 42)
        self.assertEqual(client._jobs[handle.name]["phase"], SUCCEEDED)


class ThreadsLeftAreSaid(unittest.TestCase):
    def setUp(self):
        home = tempfile.TemporaryDirectory()
        self.addCleanup(home.cleanup)
        env = mock.patch.dict(os.environ, {"ZENTHROS_CONFIG": f"{home.name}/config"})
        env.start()
        self.addCleanup(env.stop)
        os.environ.pop("ZENTHROS_JOB_ID", None)
        ending.say(io.StringIO())

    def said(self, seconds=5.0):
        deadline = time.monotonic() + seconds
        out = io.StringIO()
        while time.monotonic() < deadline:
            ending.say(out)
            if out.getvalue():
                break
            time.sleep(0.01)
        return out.getvalue()

    def test_at_the_next_call_of_the_session(self):
        client = StillRunning(MemoryBlobStore(), threads=True)
        handle, _, _ = call(double, 21, store=client.store, client=client)
        self.assertEqual(handle.result(stream_logs=False), 42)
        self.assertEqual(self.said().strip(),
                         f"zenthros: your call {handle.name} gave its value, but its process is still running "
                         f"(1 thread left: mandar_metricas). To stop it: zenthros cancel {handle.name}")
        self.assertEqual(self.said(0.05), "", "said twice")

    def test_the_next_call_says_it(self):
        with mock.patch.object(ending, "_said", ["zenthros: your call a gave its value, ..."]):
            err = io.StringIO()
            with mock.patch("sys.stderr", err):
                store = MemoryBlobStore()
                call(double, 1, store=store, client=ExecutingClient(store))
            self.assertIn("your call a gave its value", err.getvalue())

    def test_a_job_that_ends_says_nothing(self):
        client = StillRunning(MemoryBlobStore())
        handle, _, _ = call(double, 21, store=client.store, client=client)
        handle.result(stream_logs=False)
        self.assertEqual(self.said(0.5), "")

    def test_a_job_that_ended_since_says_nothing(self):
        # Cancelled after its threads were said: its condition stays, and
        # nothing runs.
        class Ended:
            def wait(self, name, timeout=None, on_status=None, until=None):
                on_status(JobStatus(phase="Cancelled", conditions=[dict(THREAD)]))
                return "Cancelled"

        ending.watch(Ended(), "zr-ended")
        self.assertEqual(self.said(0.5), "")

    def test_zenthros_jobs_says_it_while_it_runs(self):
        row = {"job": "j", "state": "running", "exit_code": None, "reason": "", "created": "", "machine": "caja",
               "function": "fit", "tasks": 1, "took_s": None, "cost_usd": None,
               "threads_left": "1 thread left: mandar_metricas"}
        self.assertIn("running (function returned, 1 thread left: mandar_metricas)", cli.jobs_table([row]))

    def test_the_runner_tells_the_hub(self):
        sent = []

        class Kept:
            def __init__(self, producer_id=None, strict=True):
                sent.append(producer_id)

            def set(self, key, value):
                sent.append((key, value))
                return self

            def publish(self, final=False):
                return {"accepted": True}

        stop = threading.Event()
        left = threading.Thread(target=stop.wait, name="mandar_metricas")
        left.start()
        try:
            with mock.patch.object(runner, "Reporter", Kept):
                runner.say_threads_left("entrenar-a1b2", io.StringIO(), grace=0.05)
        finally:
            stop.set()
            left.join()
        self.assertEqual(sent, ["zenthros-threads", (THREADS_REPORT, {"threads": ["mandar_metricas"]})])


if __name__ == "__main__":
    unittest.main()
