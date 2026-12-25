# SPDX-License-Identifier: Apache-2.0

"""A small call with the hub's store goes through the hub: the call rides in
its job, its result comes back in its report, and the store holds neither
(carried.SMALL_BYTES). A large one goes to the store as before, and a store of
your own never goes through the hub."""

import base64
import io
import os
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
import unittest
from unittest import mock

from zenthros import errors, remote
from zenthros.jobs.fake import FakeJobClient
from zenthros.remote import carried

from support import ReportAgent, own_caches
from test_cache import _placed
from test_remote import ExecutingClient, RecordingStore

HUB = "s3://hub-bucket/acme"
OWN = "s3://my-bucket/zenthros"


class ByHub(ExecutingClient):
    """A hub with its own store, which the machine and this computer reach:
    every read and write of it is in events."""

    def __init__(self):
        self.events_of_store = []
        bucket = RecordingStore(self.events_of_store)
        super().__init__(bucket)
        self.bucket = bucket
        self.store = HUB
        self.agents = []

    def submit(self, spec):
        return FakeJobClient.submit(self, spec)

    def touched(self):
        """The URIs of the store this call read or wrote."""
        return [uri for _, uri in self.events_of_store]


def double(x):
    return x * 2


def large(n):
    """n bytes that do not pack: a result packs before it is weighed."""
    import os as random

    return random.urandom(n)


def total(values):
    return sum(values)


class ThroughTheHub(unittest.TestCase):
    def setUp(self):
        self.home = tempfile.TemporaryDirectory()
        self.addCleanup(self.home.cleanup)
        env = mock.patch.dict(os.environ, {"ZENTHROS_CONFIG": f"{self.home.name}/config"})
        env.start()
        self.addCleanup(env.stop)
        os.environ.pop("ZENTHROS_JOB_ID", None)
        self.client = ByHub()
        self.configure(store="")
        placed = mock.patch("zenthros.machines.place", return_value=_placed("demo"))
        placed.start()
        self.addCleanup(placed.stop)

    def configure(self, store):
        configured = remote.configure(store=store, client=self.client, blob_store=self.client.bucket)
        configured.__enter__()
        self.addCleanup(configured.__exit__, None, None, None)

    def run_call(self, fn, *args, **kwargs):
        kwargs.setdefault("code_dir", None)
        return remote.run(fn, *args, **kwargs)

    def result_report(self, call):
        return [view.payload["zenthros.result"] for view in self.client._jobs[call.name]["reports"]
                if "zenthros.result" in (view.payload or {})][-1]

    def test_a_small_call_and_its_result_never_touch_the_store(self):
        # The store kept what a suma(2, 3) was asked and gave back, and the
        # machine loaded an S3 client for two transfers of 15 ms (2026-12-05).
        call = self.run_call(double, 21)
        self.assertEqual(call.result(stream_logs=False), 42)
        command = self.client.submitted(call.name).spec.workload.template.command
        self.assertTrue(command[-1].startswith(f"{carried.ROOT}/{call.name}/call-"), command)
        self.assertEqual(self.client.touched(), [], "the store was read or written")
        reported = self.result_report(call)
        self.assertEqual(reported["uri"], f"{HUB}/{call.name}/result.pkl", "its place in the store, for a large one")
        self.assertTrue(reported.get(carried.BYTES_KEY))

    def test_a_large_result_goes_to_the_store(self):
        call = self.run_call(large, 20_000)
        self.assertEqual(len(call.result(stream_logs=False)), 20_000)
        reported = self.result_report(call)
        self.assertNotIn(carried.BYTES_KEY, reported)
        self.assertIn(("put", f"{HUB}/{call.name}/result.pkl"), self.client.events_of_store)

    def test_a_large_result_marks_its_folder_before_it_is_written(self):
        # Its call rode in its job: with no call object, ws.clean took its
        # folder for no call's and its result stayed in the store for good
        # (the MS-A2, 2026-12-06).
        call = self.run_call(large, 20_000)
        self.assertEqual(len(call.result(stream_logs=False)), 20_000)
        env = {e.name: e.value for e in self.client.submitted(call.name).spec.workload.template.env}
        folder = f"{HUB}/{call.name}/"
        puts = [uri for op, uri in self.client.events_of_store if op == "put" and uri.startswith(folder)]
        self.assertEqual(puts, [f"{folder}call-{env['ZENTHROS_CALL_SHA256'][:16]}.hub", f"{folder}result.pkl"])
        self.assertEqual(self.client.bucket.data[puts[0]], b"")

    def test_a_large_call_goes_to_the_store_and_its_small_result_through_the_hub(self):
        weight = os.urandom(20_000)

        def weighs():
            return len(weight)

        call = self.run_call(weighs)
        self.assertEqual(call.result(stream_logs=False), 20_000)
        command = self.client.submitted(call.name).spec.workload.template.command
        self.assertTrue(command[-1].startswith(f"{HUB}/{call.name}/call-"), command)
        self.assertTrue(self.result_report(call).get(carried.BYTES_KEY))

    def test_a_map_of_small_items_never_touches_the_store(self):
        calls = remote.map(double, [1, 2, 3], code_dir=None)
        self.assertEqual(calls.result(stream_logs=False), [2, 4, 6])
        self.assertEqual(self.client.touched(), [])

    def test_your_own_store_never_goes_through_the_hub(self):
        # The hub never sees what you keep from it.
        self.configure(store=OWN)
        call = self.run_call(double, 21)
        self.assertEqual(call.result(stream_logs=False), 42)
        command = self.client.submitted(call.name).spec.workload.template.command
        self.assertTrue(command[-1].startswith(f"{OWN}/{call.name}/call-"), command)
        self.assertNotIn(carried.BYTES_KEY, self.result_report(call))
        self.assertIn(("put", f"{OWN}/{call.name}/result.pkl"), self.client.events_of_store)

    def test_a_call_made_in_a_job_goes_to_the_store(self):
        # A machine reads it there (a parent its children's results).
        with mock.patch.dict(os.environ, {"ZENTHROS_JOB_ID": "parent-uid"}):
            call = self.run_call(double, 21)
        command = self.client.submitted(call.name).spec.workload.template.command
        self.assertTrue(command[-1].startswith(f"{HUB}/{call.name}/call-"), command)

    def test_a_call_read_back_by_name_reads_its_result_from_its_report(self):
        first = self.run_call(double, 21)
        first.result(stream_logs=False)
        again = remote.get(first.name)
        self.assertEqual(again.prefix, f"{HUB}/{first.name}")
        self.assertEqual(again.result(stream_logs=False), 42)
        self.assertEqual(first.rerun().result(stream_logs=False), 42)
        self.assertEqual(self.client.touched(), [])

    def test_a_result_its_report_brought_and_the_hub_lost_says_so(self):
        # A small result is in the job's final report alone. A hub that
        # keeps reports in memory (a lab's, with no database) loses them when
        # its controller restarts, and another computer was told the job
        # "succeeded without writing" it (test_c8 on the MS-A2, 2026-12-06).
        first = self.run_call(double, 21)
        first.result(stream_logs=False)
        self.client._jobs[first.name]["reports"] = []
        self.client._jobs[first.name]["ended"] = "2026-12-06T08:00:00Z"
        with self.assertRaises(remote.RemoteError) as caught:
            remote.get(first.name).result(stream_logs=False)
        self.assertIn(f"neither its reports nor the store hold {HUB}/{first.name}/result.pkl", str(caught.exception))
        self.assertNotIn("without writing", str(caught.exception))

    def late_report(self, call, after=0.3, digests_first=False):
        """The job's end seen before its last report, which comes after
        seconds later: the agent sends one the hub could not take yet again,
        and its end does not wait for it. digests_first: its status names the
        SHA-256s already, which reach it another way."""
        try:
            self.client.wait(call.name)
        except errors.JobFailed:
            pass
        job = self.client._jobs[call.name]
        results, reports = job.get("results"), job["reports"]
        job["results"], job["reports"] = results if digests_first else [], []

        def comes():
            job["results"], job["reports"] = results, reports

        timer = threading.Timer(after, comes)
        timer.start()
        self.addCleanup(timer.join)

    def test_a_result_whose_report_comes_after_the_jobs_end_is_waited_for(self):
        # Another person's batch kept the hub busy: 5 calls of 122 were told
        # "neither its reports nor the store hold" a value that came 1.6 s
        # later (2026-12-24).
        call = self.run_call(double, 21)
        self.late_report(call)
        self.assertEqual(call.result(stream_logs=False), 42)

    def test_one_late_item_does_not_fail_its_map(self):
        calls = remote.map(double, [1, 2, 3], code_dir=None)
        self.late_report(calls)
        self.assertEqual(calls.result(stream_logs=False), [2, 4, 6])

    def test_a_value_whose_digest_came_before_it_is_waited_for(self):
        # One map of 14, on the same busy hub: the status had every item's
        # SHA-256, and one item's value came an instant later.
        calls = remote.map(double, [1, 2, 3], code_dir=None)
        self.late_report(calls, digests_first=True)
        self.assertEqual(calls.result(stream_logs=False), [2, 4, 6])

    def test_an_exception_whose_report_comes_after_the_jobs_end_is_the_functions(self):
        def fails():
            raise KeyError("the function's own")

        call = self.run_call(fails)
        self.late_report(call)
        with self.assertRaises(remote.RemoteError) as caught:
            call.result(stream_logs=False)
        self.assertEqual(caught.exception.remote_type, "KeyError")

    def test_a_job_that_ended_with_no_result_to_come_is_not_waited_for(self):
        # Killed, for memory say: its runner reported nothing.
        call = self.run_call(double, 21)
        self.client.wait(call.name)
        job = self.client._jobs[call.name]
        job["results"], job["reports"] = [], []
        self.client.exit_codes[call.name] = 137
        began = time.monotonic()
        with self.assertRaises(remote.RemoteError):
            call.result(stream_logs=False)
        self.assertLess(time.monotonic() - began, 1.0)

    def test_a_job_takes_a_small_result_as_an_argument_from_the_hub(self):
        # The store does not hold it: the job asks the hub for it through
        # its agent, and checks it against the upstream's pin.
        asked = []
        real = ReportAgent.__exit__

        def keep(agent, *exc):
            asked.extend(agent.asked)
            return real(agent, *exc)

        with mock.patch.object(ReportAgent, "__exit__", keep):
            first = self.run_call(double, 21)
            second = self.run_call(double, first)
            self.assertEqual(second.result(stream_logs=False), 84)
        self.assertEqual(asked, [(first.name, f"{HUB}/{first.name}/result.pkl")])
        self.assertEqual(self.client.touched(), [])

    def test_a_job_takes_a_large_result_from_the_store(self):
        first = self.run_call(large, 20_000)
        second = self.run_call(len, first)
        self.assertEqual(second.result(stream_logs=False), 20_000)
        self.assertIn(("get", f"{HUB}/{first.name}/result.pkl"), self.client.events_of_store)

    def test_a_result_written_over_in_the_reports_is_refused(self):
        first = self.run_call(double, 21)
        first.result(stream_logs=False)
        entry = self.result_report(first)
        entry[carried.BYTES_KEY] = base64.b64encode(b"not the result").decode()
        second = self.run_call(double, first)
        with self.assertRaises(remote.RemoteError) as caught:
            second.result(stream_logs=False)
        self.assertIn("refusing to unpickle", str(caught.exception))


class OnAMachine(unittest.TestCase):
    """The runner as a machine runs it, in a process of its own."""

    def test_a_small_call_loads_no_s3_client_on_the_machine(self):
        # botocore was ~110 ms of import and 85-160 ms of client on every
        # call, for two transfers of 15 ms (2026-12-05).
        client = ByHub()
        with tempfile.TemporaryDirectory() as home, \
                mock.patch.dict(os.environ, {"ZENTHROS_CONFIG": f"{home}/config"}), \
                mock.patch("zenthros.machines.place", return_value=_placed("demo")), \
                remote.configure(store="", client=client, blob_store=client.bucket):
            os.environ.pop("ZENTHROS_JOB_ID", None)
            call = remote.run(double, 21, code_dir=None)
            template = client.submitted(call.name).spec.workload.template
            env = {e.name: e.value for e in template.env}
            with tempfile.TemporaryDirectory() as work, ReportAgent(client, call.name) as endpoint:
                with tarfile.open(fileobj=io.BytesIO(base64.b64decode(template.source.inline))) as tar:
                    tar.extractall(work, filter="data")
                own_caches()  # what the runner installs, on a Python without its packages
                machine = {k: v for k, v in os.environ.items()
                           if k == "ZENTHROS_ENV_CACHE" or not k.startswith(("ZENTHROS_", "TASK_", "AWS_"))}
                machine.pop("PYTHONPATH", None)
                machine.update(env, ZENTHROS_REPORT_ENDPOINT=endpoint, ZENTHROS_JOB_ID=call.name,
                               AWS_ACCESS_KEY_ID="none", AWS_SECRET_ACCESS_KEY="none", AWS_REGION="us-east-1")
                proc = subprocess.run([sys.executable, "-X", "importtime", *template.command[1:]], cwd=work, env=machine,
                                      capture_output=True, text=True, timeout=120)
            self.assertEqual(proc.returncode, 0, proc.stderr[-3000:])
            # Not the runner's own words: on a Python without them it says it
            # installs its packages, boto3 among them.
            imported = "\n".join(line for line in proc.stderr.splitlines() if line.startswith("import time:"))
            self.assertIn("zenthros.remote.runner", imported, "importtime said nothing")
            self.assertNotIn("botocore", imported)
            self.assertNotIn("boto3", imported)
            self.assertEqual(call.result(stream_logs=False), 42)


if __name__ == "__main__":
    unittest.main()
