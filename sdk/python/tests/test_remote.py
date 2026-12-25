# SPDX-License-Identifier: Apache-2.0

"""zenthros.run / zenthros.cloud and the remote runner, without a cluster.

ExecutingClient runs each submitted job's command in-process (the call's
code extracted into a directory of its own, as the agent does), so a whole
round trip — store the call, submit, run it, read the result — runs here.
The e2e against Floci is tests/e2e/test_remote_floci.py.

Smaller edges of zenthros.run (audit 2026-10-03 SDK-5, SDK-6, SDK-9,
SDK-10, SDK-12).
"""
import asyncio
import base64
import contextlib
import functools
import hashlib
import io
import json
import os
import pickle
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
import types
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import cloudpickle

import zenthros
from zenthros import errors, remote
from zenthros.core.storage import MemoryBlobStore
from zenthros.jobs import logrecords
from zenthros.jobs.fake import FakeJobClient
from zenthros.jobs.follow import FollowedLog
from zenthros.jobs.handle import FAILED, SUCCEEDED, JobStatus
from zenthros.jobs.http import HTTPJobClient
from zenthros.remote import bundle
from zenthros.remote.call import runner_packages
from zenthros.view import Backend

from support import FakeAPI, ReportAgent, execute, machine_side, record, reporting

STORE = "s3://zr-test/calls"


def double(x):
    return 2 * x


async def awaited(x):
    await asyncio.sleep(0)
    return x + 1


def counted(n):
    yield from range(n)


async def streamed(n):
    yield n


def scaled(x, by=1):
    return x * by


def frozen():
    raise errors.CheckpointFrozen("CHECKPOINT_FROZEN", "phase sum seq 9 was not acked: replacement submitted")


def touch(path):
    Path(path).write_text("ran")
    return path


def exit_with(code):
    raise SystemExit(code)


def explode(message):
    raise ValueError(message)


class QuotaExceeded(Exception):
    """Its __init__ takes more than args holds: pickle alone can't rebuild it."""

    def __init__(self, message, code):
        super().__init__(message)
        self.code = code


def over_quota():
    raise QuotaExceeded("32 vCPU", code="L-1216C47A")

# A script's functions: __module__ is __main__, and the machine has no such
# script. total hands chunk to multiprocessing, which pickles it by name.
MAIN_SCRIPT = """
import multiprocessing

def chunk(n):
    return n * n

def total(n):
    with multiprocessing.get_context("fork").Pool(2) as pool:
        return sum(pool.map(chunk, range(n)))
"""


def main_function(name):
    namespace = {"__name__": "__main__"}
    exec(compile(MAIN_SCRIPT, "script.py", "exec"), namespace)
    return namespace[name]


class Squares(zenthros.Task):
    """A Task goes to zenthros.run as the call itself."""

    policy = zenthros.CheckpointPolicy(every=1)
    stop_on_notice = True

    def __init__(self, n):
        self.n = n

    def setup(self):
        self.total = 0

    def steps(self):
        return self.n

    def step(self, i):
        self.total += i * i

    def state(self):
        return {"total": self.total}

    def restore(self, state):
        self.total = state["total"]

    def result(self):
        return self.total


class RecordingStore(MemoryBlobStore):
    def __init__(self, events):
        super().__init__()
        self.events = events

    def put(self, uri, payload):
        self.events.append(("put", uri))
        return super().put(uri, payload)

    def get(self, uri):
        self.events.append(("get", uri))
        return super().get(uri)


class ExecutingClient(FakeJobClient):
    """Runs a job's `python -m zenthros.remote exec URI` at wait()."""

    def __init__(self, store, events=None):
        super().__init__()
        self.store = store
        self.machine_store = store
        self.machine_out = io.StringIO()
        self.events = events if events is not None else []
        self.exit_codes = {}
        # Pin each upstream's results in a dependent's env, as the
        # controller does from the upstream's status.
        self.pin_upstreams = True

    def submit(self, spec):
        uri = spec.spec.workload.template.command[-1]
        self.events.append(("submit", uri, uri in self.store.data))
        return super().submit(spec)

    def delete(self, job_id, uid=None):
        # Its run goes with it: one sent again by that name runs.
        super().delete(job_id, uid)
        self.exit_codes.pop(job_id, None)

    def wait(self, job_id, timeout=None, on_reschedule=None, cancel_on_timeout=False, on_status=None, until=None):
        """What the controller and the machine do: upstreams first (dependsOn),
        then the command once per task."""
        if job_id in self.exit_codes:
            return self._ended(job_id, on_status)
        job = self.submitted(job_id)
        for upstream in job.spec.depends_on:
            try:
                self.wait(upstream)
            except errors.JobFailed:
                self.exit_codes[job_id] = "DEPENDENCY_FAILED"
                return self._ended(job_id, on_status)
        self.events.append(("wait", job_id))
        pins = {}
        for upstream in job.spec.depends_on if self.pin_upstreams else ():
            results = self._jobs[upstream].get("results")
            if results:
                pins[upstream] = remote.results_pin((r["uri"], r["sha256"]) for r in results)
        template = job.spec.workload.template
        tasks = template.distribution.count if template.distribution else 1
        # The digest of call.pkl the spec pins, as the machine gets it.
        pinned = {e.name: e.value for e in template.env or []}
        codes = []
        # The runner reports each result's digest to the agent, which keeps
        # it in the job's reports, where result() reads it (SEC-4).
        with tempfile.TemporaryDirectory() as work, _cwd(work), _restore_path(), ReportAgent(self, job_id) as endpoint, \
                mock.patch.dict(os.environ, {"ZENTHROS_CALL_SHA256": pinned.get("ZENTHROS_CALL_SHA256", ""),
                                             "ZENTHROS_REPORT_ENDPOINT": endpoint,
                                             "ZENTHROS_UPSTREAM_RESULTS": json.dumps(pins)}):
            if template.source and template.source.inline:
                with tarfile.open(fileobj=io.BytesIO(base64.b64decode(template.source.inline))) as tar:
                    tar.extractall(work, filter="data")
            for index in range(tasks):
                # As on a machine: TASK_INDEX only when the job is distributed.
                task = {"TASK_INDEX": str(index), "TASK_COUNT": str(tasks)} if template.distribution else {}
                with mock.patch.dict(os.environ, task):
                    codes.append(remote.execute(template.command[-1], blob_store=self.machine_store, out=self.machine_out))
        self.exit_codes[job_id] = max(codes)
        # The controller keeps each reported result digest in the job's
        # status too, past the report store.
        self._jobs[job_id]["results"] = [
            view.payload["zenthros.result"] for view in self._jobs[job_id]["reports"]
            if isinstance((view.payload or {}).get("zenthros.result"), dict)]
        return self._ended(job_id, on_status)

    def _ended(self, job_id, on_status):
        code = self.exit_codes[job_id]
        self._jobs[job_id]["phase"] = SUCCEEDED if code == 0 else FAILED
        self._jobs[job_id]["exit_code"] = code if isinstance(code, int) else None
        self.seen_end(job_id, on_status)
        if code == "DEPENDENCY_FAILED":
            raise errors.JobFailed(f"job {job_id}: a dependency failed", reasons=[{"code": "DEPENDENCY_FAILED"}])
        if code != 0:
            raise errors.JobFailed(f"job {job_id} failed", reasons=[{"code": "PROCESS_FAILED"}])
        return SUCCEEDED


@contextlib.contextmanager
def _cwd(path):
    before = os.getcwd()
    os.chdir(path)
    try:
        yield
    finally:
        os.chdir(before)


@contextlib.contextmanager
def _restore_path():
    import sys

    before = list(sys.path)
    try:
        yield
    finally:
        sys.path[:] = before


def call(fn, *args, store=None, client=None, ship_sdk=True, **kwargs):
    store = store if store is not None else MemoryBlobStore()
    client = client if client is not None else ExecutingClient(store)
    kwargs.setdefault("on", "demo-ml")
    kwargs.setdefault("code_dir", None)
    with remote.configure(store=STORE, client=client, blob_store=store, ship_sdk=ship_sdk):
        return remote.run(fn, *args, **kwargs), client, store


class RunTest(unittest.TestCase):
    def test_call_is_stored_before_the_job_exists(self):
        events = []
        store = RecordingStore(events)
        handle, _, _ = call(double, 21, store=store, client=ExecutingClient(store, events))
        puts = [e for e in events if e[0] == "put"]
        submit = [e for e in events if e[0] == "submit"][0]
        self.assertEqual(puts[0][1], handle.call_uri)
        self.assertTrue(submit[2], "submit ran before the call was in the store")
        self.assertLess(events.index(puts[0]), events.index(submit))

    def test_result_is_read_only_after_the_job_ended(self):
        events = []
        store = RecordingStore(events)
        handle, _, _ = call(double, 21, store=store, client=ExecutingClient(store, events))
        self.assertEqual(handle.result(), 42)
        wait = events.index(("wait", handle.name))
        result_gets = [i for i, e in enumerate(events) if e == ("get", f"{handle.prefix}/result.pkl")]
        self.assertTrue(result_gets and min(result_gets) > wait)

    def test_an_async_function_gives_what_it_awaits(self):
        for mapped in (False, True):
            store = RecordingStore([])
            client = ExecutingClient(store, [])
            if mapped:
                with remote.configure(store=STORE, client=client, blob_store=store, on="demo-ml"):
                    self.assertEqual(remote.map(awaited, [1, 2]).result(), [2, 3])
            else:
                self.assertEqual(call(awaited, 1, store=store, client=client)[0].result(), 2)

    def test_a_function_that_yields_is_refused_before_anything_is_sent(self):
        class Reader:
            def lines(self):
                yield 1

        events = []
        store = RecordingStore(events)
        client = ExecutingClient(store, events)
        with remote.configure(store=STORE, client=client, blob_store=store, on="demo-ml"):
            for send in (lambda: remote.run(counted, 3), lambda: remote.run(streamed, 3), lambda: remote.map(counted, [3]),
                         lambda: remote.cloud(counted).remote(3), lambda: remote.cloud(counted).map([3]),
                         lambda: remote.cloud(Reader)().lines.remote(), lambda: remote.run(functools.partial(counted, 3))):
                with self.assertRaisesRegex(errors.ValidationError, "yields.*return a list"):
                    send()
        self.assertEqual(events, [])

    def test_arguments_the_function_does_not_take_are_refused_before_anything_is_sent(self):
        class Reader:
            def lines(self, path, limit=3):
                return path

        @functools.wraps(double)
        def twice(*args, **kwargs):
            return double(*args[1:], **kwargs)

        events = []
        store = RecordingStore(events)
        client = ExecutingClient(store, events)
        lines = remote.cloud(Reader)().lines
        with remote.configure(store=STORE, client=client, blob_store=store, on="demo-ml"):
            for send, says in (
                    (lambda: remote.run(double), r"double\(x\): missing a required argument: 'x'"),
                    (lambda: remote.run(double, 1, params={"y": 2}), "got an unexpected keyword argument 'y'"),
                    (lambda: remote.serve(double, port=80), "missing a required argument: 'x'"),
                    (lambda: remote.cloud(double).remote(1, 2), "too many positional arguments"),
                    (lambda: lines.remote(), "missing a required argument: 'path'"),
                    (lambda: lines.map([{"path": "a"}, {"root": "b"}]),
                     "item 1, a dict of keyword arguments: .*missing a required argument: 'path'"),
                    (lambda: remote.cloud(double).map([{"a": 1}]), "item 0, a dict of keyword arguments"),
                    (lambda: remote.map(functools.wraps(double)(lambda: 0), [1]), "item 0: .*too many positional")):
                with self.assertRaisesRegex(errors.ValidationError, says):
                    send()
            self.assertEqual(events, [])
            # A decorator may give the function what the call does not.
            self.assertEqual(remote.run(twice, "session", 4).result(), 8)

    def test_job_runs_the_call_on_the_pool(self):
        with mock.patch.dict(os.environ, {remote.REMOTE_ENV: json.dumps({"AWS_ENDPOINT_URL_S3": "http://h:4566"})}):
            handle, client, store = call(double, 1, env={"EXTRA": "1"}, cpu="8", gpu="A10G", spot=True)
        job = client.submitted(handle.name)
        manifest = job.to_manifest()
        spec = manifest["spec"]
        self.assertEqual(spec["poolRef"], "demo-ml")
        self.assertEqual(spec["workload"]["kind"], "Job")
        template = spec["workload"]["template"]
        self.assertEqual(template["command"],
                         ["python3", "-m", "zenthros.remote", "exec", handle.call_uri])
        self.assertEqual(template["artifacts"], {"output": f"{STORE}/{handle.name}"})
        self.assertEqual({e["name"]: e["value"] for e in template["env"]},
                         {"AWS_ENDPOINT_URL_S3": "http://h:4566", "EXTRA": "1",
                          "ZENTHROS_CHECKPOINT_PREFIX": f"{STORE}/{handle.name}",
                          "ZENTHROS_CALL_SHA256": hashlib.sha256(store.get(handle.call_uri)).hexdigest(),
                          "ZENTHROS_RUNNER_PACKAGES": " ".join(runner_packages(STORE)),
                          "ZENTHROS_RUNNER_PYTHON": "%d.%d" % sys.version_info[:2]})
        self.assertEqual(spec["compute"], {"cpu": "8", "gpuCount": 1, "gpuModel": "A10G", "purchaseOption": "Spot"})
        self.assertEqual(spec["resilience"], {"onWorkerLost": "Reschedule", "replace": ["Reuse", "Create"]})
        self.assertEqual(manifest["metadata"]["labels"], {"zenthros.ai/remote": "true"})
        self.assertTrue(handle.name.startswith("zr-double-"))

    def test_the_call_carries_the_sdk_that_runs_it(self):
        handle, client, _ = call(double, 1)
        inline = client.submitted(handle.name).spec.workload.template.source.inline
        with tarfile.open(fileobj=io.BytesIO(base64.b64decode(inline))) as tar:
            names = set(tar.getnames())
        self.assertIn("zenthros/remote/runner.py", names)
        self.assertIn("zenthros/remote/__main__.py", names)
        self.assertIn("zenthros/jobs/spec.py", names)
        self.assertIn("zenthros/core/checkpoint.py", names)
        self.assertIn("zenthros/core/task.py", names)
        handle, client, _ = call(double, 1, ship_sdk=False)
        self.assertIsNone(client.submitted(handle.name).spec.workload.template.source)

    def test_a_project_with_its_own_zenthros_keeps_it(self):
        with tempfile.TemporaryDirectory() as project:
            Path(project, "zenthros").mkdir()
            Path(project, "zenthros", "remote.py").write_bytes(b"# the project's\n")
            with tarfile.open(fileobj=io.BytesIO(remote.pack_code(project))) as tar:
                self.assertEqual(tar.getnames(), ["zenthros/remote.py"])
                self.assertEqual(tar.extractfile("zenthros/remote.py").read(), b"# the project's\n")

    def test_resilience_follows_the_placement(self):
        spec = lambda **kw: client.submitted(call(double, 1, client=client, **kw)[0].name).to_manifest()["spec"]
        client = FakeJobClient()
        self.assertEqual(spec(on=Backend(id="b1"))["resilience"], {"onWorkerLost": "Reschedule", "replace": ["Backends"]})
        # How many machines a call may lose is the controller's default, not retries=.
        self.assertNotIn("workerLostRetryLimit", spec(retries=2, retry_on=ConnectionError)["resilience"])
        self.assertEqual(spec(resilient=False)["resilience"], {"onWorkerLost": "Fail"})

    def test_labels_python_and_env_python(self):
        client = FakeJobClient()
        handle, _, _ = call(double, 1, client=client, labels={"zenthros.ai/e2e": "true"}, python="/opt/zenthros/bin/python3")
        job = client.submitted(handle.name)
        self.assertEqual(job.labels, {"zenthros.ai/e2e": "true", "zenthros.ai/remote": "true"})
        self.assertEqual(job.spec.workload.template.command[0], "/opt/zenthros/bin/python3")
        with mock.patch.dict(os.environ, {remote.PYTHON_ENV: "/opt/py/bin/python"}):
            handle, _, _ = call(double, 1, client=client)
        self.assertEqual(client.submitted(handle.name).spec.workload.template.command[0], "/opt/py/bin/python")

    def test_resilient_false_fails_with_the_machine(self):
        # With nothing said the CRD moves the job (spec.resilience.onWorkerLost
        # defaults to Reschedule), which is what resilient=False promises not to do.
        handle, client, _ = call(double, 1, resilient=False)
        self.assertEqual(client.submitted(handle.name).spec.resilience.on_worker_lost, "Fail")

    def test_resilient_moves_it(self):
        handle, client, _ = call(double, 1)
        self.assertEqual(client.submitted(handle.name).spec.resilience.on_worker_lost, "Reschedule")

    def test_run_needs_a_place(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            with remote.configure(client=FakeJobClient(), blob_store=MemoryBlobStore(), store=STORE), \
                    self.assertRaises(errors.ValidationError):
                remote.run(double, 1)

    def test_value_comes_back(self):
        handle, client, _ = call(double, 21)
        self.assertEqual(handle.result(), 42)
        self.assertEqual(client.exit_codes[handle.name], 0)
        self.assertEqual(handle.machine["python"].rsplit(".", 1)[0], remote.python_version())
        self.assertGreaterEqual(handle.overhead()["compute"], 0)

    def test_a_maps_compute_spans_its_first_start_to_its_last_finish(self):
        # A map of three trainers took 189 s and overhead() said compute 33 s,
        # the first task's (wave 7, 2026-11-20): each record's timings were
        # kept only if none was there yet.
        call = SimpleNamespace(timings={"submitted": 100.0}, machine={}, attempts=None)
        for started, finished in ((103.0, 134.0), (139.0, 188.0), (101.5, 102.0)):
            remote.RemoteCall._record(call, {"timings": {"started": started, "finished": finished}})
        call.timings["finished"] = 190.0
        self.assertEqual(remote.RemoteCall.overhead(call), {"queue_and_start": 1.5, "compute": 86.5, "total": 90.0})

    def test_remote_exception_is_raised_here_with_its_traceback(self):
        handle, client, _ = call(explode, "boom")
        with self.assertRaises(remote.RemoteError) as caught:
            handle.result()
        err = caught.exception
        self.assertEqual(client.exit_codes[handle.name], remote.EXIT_ERROR)
        self.assertEqual(err.remote_type, "ValueError")
        self.assertIn("boom", err.remote_traceback)
        self.assertIn("explode", err.remote_traceback)
        self.assertIsInstance(err.__cause__, ValueError)

    def test_a_failure_shows_the_callers_lines_and_none_of_the_runners(self):
        # cloudpickle 3.1.3 names every function's file "<dynamic-code>".
        import cloudpickle.cloudpickle as cp

        reduce_code = cp.Pickler.dispatch_table[types.CodeType]

        def without_its_file(code):
            make, args = reduce_code(code)
            return make, tuple("<dynamic-code>" if arg == code.co_filename else arg for arg in args)

        bundle._pickler_that_names_files.cache_clear()
        self.addCleanup(bundle._pickler_that_names_files.cache_clear)
        with mock.patch.dict(cp.Pickler._dispatch_table, {types.CodeType: without_its_file}):
            handle, client, _ = call(explode, "boom")
        with self.assertRaises(remote.RemoteError) as caught:
            handle.result()
        trace = caught.exception.remote_traceback
        self.assertIn(f'File "{__file__}", line', trace)
        self.assertIn("    raise ValueError(message)\n", trace)
        self.assertNotIn("runner.py", trace)
        self.assertIn(trace, str(caught.exception))

    def test_an_exception_whose_init_takes_other_arguments_comes_back_whole(self):
        handle, _, _ = call(over_quota)
        with self.assertRaises(remote.RemoteError) as caught:
            handle.result()
        cause = caught.exception.__cause__
        self.assertIsInstance(cause, QuotaExceeded)
        self.assertEqual(cause.args, ("32 vCPU",))
        self.assertEqual(cause.code, "L-1216C47A")

    @machine_side
    def test_a_script_function_can_hand_its_helpers_to_multiprocessing(self):
        total = main_function("total")
        self.assertEqual(total.__module__, "__main__")
        handle, client, _ = call(total, 10)
        self.assertEqual(handle.result(), sum(n * n for n in range(10)))
        import sys

        self.assertIsNot(sys.modules["__main__"].__dict__.get("chunk"), main_function("chunk"))

    def test_other_python_is_refused_before_the_function_runs(self):
        store = MemoryBlobStore()
        marker = Path(tempfile.mkdtemp(), "ran")
        handle, client, _ = call(touch, str(marker), store=store, client=FakeJobClient())
        uri = handle.call_uri
        envelope = pickle.loads(store.get(uri))
        envelope["python"] = "3.99"
        store.put(uri, pickle.dumps(envelope))
        out = io.StringIO()
        with reporting(client, handle.name):
            self.assertEqual(execute(uri, store, out=out), remote.EXIT_MISMATCH)
        self.assertFalse(marker.exists(), "the function ran under another Python")
        self.assertIn("Python 3.99", out.getvalue())
        # What to do, in the machine's minor: a person with Ubuntu's 3.12 and a
        # This computer of 3.13 read only "needs the same minor" (A2, wave 7).
        from zenthros.remote import bundle

        there = bundle.python_version()
        self.assertIn(f"run this from Python {there} (a venv: uv venv --python {there})", out.getvalue())
        with self.assertRaises(remote.RemoteError) as caught:
            handle.result(stream_logs=False)
        self.assertEqual(caught.exception.remote_type, "PythonVersionMismatch")
        self.assertIn(f"uv venv --python {there}", str(caught.exception))

    def test_a_superseded_attempt_writes_no_result(self):
        store = MemoryBlobStore()
        handle, _, _ = call(frozen, store=store, client=FakeJobClient())
        out = io.StringIO()
        self.assertEqual(execute(handle.call_uri, store, out=out), remote.EXIT_SUPERSEDED)
        self.assertNotIn(f"{handle.prefix}/result.pkl", store.data)
        self.assertIn("superseded", out.getvalue())

    def test_an_attempt_that_stops_after_a_notice_leaves_the_result_to_its_replacement(self):
        with tempfile.TemporaryDirectory() as d:
            notice = Path(d, "notice.json")
            with mock.patch.dict(os.environ, {"ZENTHROS_PREEMPT_FILE": str(notice)}):
                stopped, _, store = call(exit_with, 0, client=FakeJobClient())
                # Without a notice, an exit is the call's outcome.
                out = io.StringIO()
                self.assertEqual(execute(stopped.call_uri, store, out=out), remote.EXIT_ERROR)
                self.assertIn(f"{stopped.prefix}/result.pkl", store.data)

                notice.write_text('{"source": "aws-imds", "action": "terminate"}')
                stopped, _, store = call(exit_with, 0, client=FakeJobClient())
                out = io.StringIO()
                self.assertEqual(execute(stopped.call_uri, store, out=out),
                                 remote.EXIT_SUPERSEDED)
                self.assertNotIn(f"{stopped.prefix}/result.pkl", store.data)
                self.assertIn("interruption notice", out.getvalue())

                # One that finishes anyway has the answer: it is written.
                finished, _, store = call(double, 4, client=FakeJobClient())
                self.assertEqual(execute(finished.call_uri, store, out=io.StringIO()), 0)
                self.assertIn(f"{finished.prefix}/result.pkl", store.data)

    def test_a_task_is_a_call(self):
        from support import job

        handle, _, _ = call(Squares(4))
        self.assertTrue(handle.name.startswith("zr-squares-"), handle.name)
        self.assertEqual(handle.result(), 0 + 1 + 4 + 9)

        # At the notice it saves its step and stops: no result from this
        # attempt; the replacement resumes from that save.
        with tempfile.TemporaryDirectory() as d:
            notice = Path(d, "notice.json")
            notice.write_text('{"source": "aws-imds", "action": "terminate"}')
            stopped, _, store = call(Squares(4), client=FakeJobClient())
            with job(MemoryBlobStore(), env={"ZENTHROS_PREEMPT_FILE": str(notice)}) as agent:
                out = io.StringIO()
                code = execute(stopped.call_uri, store, out=out)
        self.assertEqual(code, remote.EXIT_SUPERSEDED)
        self.assertNotIn(f"{stopped.prefix}/result.pkl", store.data)
        self.assertIn("StoppedOnNotice", out.getvalue())
        self.assertEqual([(c["phase"], c["complete"]) for c in agent.acked], [("Squares", False)])

    def test_matching_python_runs_the_function(self):
        marker = Path(tempfile.mkdtemp(), "ran")
        self.assertEqual(call(touch, str(marker))[0].result(), str(marker))
        self.assertTrue(marker.exists())

    def test_package_drift_is_reported_not_fatal(self):
        store = MemoryBlobStore()
        handle, _, _ = call(double, 5, store=store, client=FakeJobClient())
        uri = handle.call_uri
        envelope = pickle.loads(store.get(uri))
        envelope["packages"] = {"cloudpickle": "0.0.1", "no-such-dist-zr": "1.0"}
        store.put(uri, pickle.dumps(envelope))
        out = io.StringIO()
        self.assertEqual(execute(uri, store, out=out), 0)
        self.assertIn("cloudpickle 0.0.1 (here", out.getvalue())
        # Every package the caller had loaded, not the function's: silence.
        self.assertNotIn("no-such-dist-zr", out.getvalue())

    def test_a_package_the_machine_lacks_says_how_to_bring_it(self):
        def needs(name):
            raise ModuleNotFoundError(f"No module named '{name}'")

        with mock.patch.object(bundle, "_owners", lambda: {"sklearn": ["scikit-learn"]}):
            for name, brings in (("sklearn", 'packages=["scikit-learn"]'), ("no_such_zr", 'packages=["no_such_zr"]'),
                                 ("json", ""), ("sklearn.nothing", "")):
                with self.subTest(name), self.assertRaises(remote.RemoteError) as raised:
                    call(needs, name)[0].result()
                last = str(raised.exception).splitlines()[-1]
                self.assertIn(brings or "ModuleNotFoundError: No module named", last)

    def test_a_notebooks_own_kernel_is_not_the_callers_packages(self):
        """Every call from a notebook said that debugpy, ipykernel and a dozen
        more were missing there, or of another version."""
        requires = {"ipykernel": ["debugpy", "jupyter-client"], "jupyter-client": ["python-dateutil"], "zenthros": []}
        dists = {"ipykernel": "ipykernel", "debugpy": "debugpy", "dateutil": "python-dateutil", "numpy": "numpy"}
        modules = dict.fromkeys(dists)
        bundle._kernel_distributions.cache_clear()
        self.addCleanup(bundle._kernel_distributions.cache_clear)
        with mock.patch.object(bundle, "_owners", lambda: {m: [d] for m, d in dists.items()}), \
                mock.patch.object(bundle, "_version", lambda dist: "1.0"), \
                mock.patch.object(bundle, "_requires", lambda dist: requires.get(dist, [])), \
                mock.patch.dict(sys.modules, modules):
            self.assertEqual(bundle.loaded_packages(), {"numpy": "1.0"})
            del sys.modules["ipykernel"]
            self.assertEqual(set(bundle.loaded_packages()), {"debugpy", "python-dateutil", "numpy"})

    def test_a_failure_without_a_traceback_has_no_title_for_one(self):
        """An environment that failed to build, a Python of another version:
        the record has no traceback, and the message ended in an empty title."""
        handle, _, _ = call(double, 1, store=MemoryBlobStore(), client=FakeJobClient())
        said = str(handle._error({"type": "EnvironmentFailed", "message": "uv could not resolve polars", "traceback": ""}))
        self.assertNotIn("remote traceback", said)
        self.assertIn("EnvironmentFailed: uv could not resolve polars", said)
        said = str(handle._error({"type": "ValueError", "message": "bad", "traceback": "Traceback (most recent...)\n"}))
        self.assertIn("--- remote traceback ---\nTraceback", said)

    def test_failed_job_without_result_names_the_logs(self):
        store = MemoryBlobStore()
        client = FakeJobClient()
        handle, _, _ = call(double, 1, store=store, client=client)
        client.fail(handle.name)
        with self.assertRaises(remote.RemoteError) as caught:
            handle.result(stream_logs=False)
        self.assertIn("last log lines", str(caught.exception))
        self.assertIsInstance(caught.exception.__cause__, errors.JobFailed)

    def test_closures_travel_by_value(self):
        base = 10

        def add(x):
            return x + base

        self.assertEqual(call(add, 5)[0].result(), 15)
        self.assertEqual(call(lambda x: x * 3, 5)[0].result(), 15)

    def test_the_package_does_not_import_the_runner(self):
        # `python -m zenthros.remote` warns, and may run twice, if importing
        # zenthros already imported it.
        import subprocess
        import sys

        code = "import sys, zenthros; print('zenthros.remote' in sys.modules)"
        out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True,
                             cwd=Path(__file__).resolve().parents[1], check=True)
        self.assertEqual(out.stdout.strip(), "False")
        self.assertIs(zenthros.run, remote.run)

    def test_code_dir_travels_and_imports_on_the_machine(self):
        with tempfile.TemporaryDirectory() as project:
            Path(project, "zr_helper_mod.py").write_text("def triple(x):\n    return 3 * x\n")

            def uses_helper(x):
                import zr_helper_mod

                return zr_helper_mod.triple(x)

            handle, _, _ = call(uses_helper, 7, code_dir=project)
            self.assertEqual(handle.result(), 21)

    def test_function_of_a_project_module_travels_by_value(self):
        import importlib
        import sys

        with tempfile.TemporaryDirectory() as project:
            Path(project, "zr_local_fns.py").write_text("def quad(x):\n    return 4 * x\n")
            sys.path.insert(0, project)
            try:
                module = importlib.import_module("zr_local_fns")
                self.assertTrue(remote.is_project_module(module))
                store = MemoryBlobStore()
                handle, _, _ = call(module.quad, 3, store=store, client=ExecutingClient(store))
            finally:
                sys.path.remove(project)
                sys.modules.pop("zr_local_fns", None)
            # The module is gone here, as it is on the machine: only a
            # by-value pickle still runs.
            self.assertEqual(handle.result(), 12)
            self.assertNotIn("zr_local_fns", cloudpickle.list_registry_pickle_by_value())

    def test_a_module_the_caller_registered_by_value_stays_registered(self):
        # cloudpickle raises nothing for a module already registered: the
        # SDK's own registration for one pickle must not undo the caller's.
        import importlib
        import sys

        from zenthros.remote import bundle

        with tempfile.TemporaryDirectory() as project:
            Path(project, "zr_caller_registered.py").write_text("def quint(x):\n    return 5 * x\n")
            sys.path.insert(0, project)
            try:
                module = importlib.import_module("zr_caller_registered")
                cloudpickle.register_pickle_by_value(module)
                bundle.dumps(module.quint, module.quint)
                self.assertIn("zr_caller_registered", cloudpickle.list_registry_pickle_by_value())
            finally:
                if "zr_caller_registered" in cloudpickle.list_registry_pickle_by_value():
                    cloudpickle.unregister_pickle_by_value(module)
                sys.path.remove(project)
                sys.modules.pop("zr_caller_registered", None)

    def test_installed_modules_go_by_reference(self):
        import json as stdlib_json

        self.assertFalse(remote.is_project_module(stdlib_json))
        self.assertFalse(remote.is_project_module(cloudpickle))

    def test_cloud_calls_locally_unless_asked(self):
        store = MemoryBlobStore()
        client = ExecutingClient(store)
        f = zenthros.cloud(code_dir=None)(double)
        self.assertEqual(f(4), 8)
        self.assertEqual(client._order, [], "calling the function submitted a job")
        with remote.configure(store=STORE, client=client, blob_store=store, on="demo-ml"):
            self.assertEqual(f.remote(4), 8)
            self.assertEqual(len(client._order), 1)
            pending = f.submit(5)
            self.assertEqual(f.map([1, 2]).result(), [2, 4])
        self.assertIsInstance(pending, remote.RemoteCall)
        self.assertEqual(pending.result(), 10)
        self.assertEqual(f.__name__, "double")
        self.assertEqual(f.with_options(cpu="4").options["cpu"], "4")

    def test_the_decorators_options_are_each_calls_unless_it_says_another(self):
        store = MemoryBlobStore()
        client = ExecutingClient(store)
        f = zenthros.cloud(code_dir=None, on="demo-llm", params={"by": 3})(scaled)
        with remote.configure(store=STORE, client=client, blob_store=store, on="demo-ml"):
            one = f.submit(4)
            other = f.submit(4, on="demo-ml", params={"by": 5})
            # Its params are every task's, as shared's: a config gives the others.
            mapped = f.map([1, {"x": 2}])
            self.assertEqual((one.result(), other.result(), mapped.result()), (12, 20, [3, 6]))
        self.assertEqual(client.submitted(one.name).spec.pool_ref, "demo-llm", "the decorator's on= was dropped")
        self.assertEqual(client.submitted(other.name).spec.pool_ref, "demo-ml")
        self.assertEqual(client.submitted(mapped.name).spec.pool_ref, "demo-llm")

    def test_a_decorator_option_that_is_not_runs_is_refused_where_it_is_written(self):
        with self.assertRaisesRegex(errors.ValidationError, r"\['gpux'\] are not run\(\)'s options.*params="):
            zenthros.cloud(gpux=1)(double)

    def test_a_decorator_option_a_map_cannot_honor_is_refused_by_name(self):
        f = zenthros.cloud(code_dir=None, cache=True)(double)
        store = MemoryBlobStore()
        with remote.configure(store=STORE, client=ExecutingClient(store), blob_store=store, on="demo-ml"):
            with self.assertRaisesRegex(errors.ValidationError, r"double\.map: the decorator's \['cache'\].*"
                                                                r"with_options\(cache=False\)"):
                f.map([1])
            self.assertEqual(f.with_options(cache=False).map([1, 2]).result(), [2, 4])


class FakeProc:
    def __init__(self, lines, position=None):
        self.stdout = iter(lines)
        self.position = position

    def wait(self, timeout=None):
        return 0

    def poll(self):
        return 0


class RecordStreams:
    """A client whose followed log is the next stream of records, read from
    where the last one left off, as HTTPJobClient reads zenthros-api's."""

    def __init__(self, streams):
        self.streams, self.afters = list(streams), []

    def follow_logs(self, name, after=None, tail=None):
        self.afters.append(after)
        text = logrecords.Text(after)
        pieces = self.streams.pop(0) if self.streams else []
        return FakeProc(logrecords.follow_lines(pieces, text), text.position)


class LogFollowerTest(unittest.TestCase):
    def follow(self, client):
        out = io.StringIO()
        follower = remote._LogFollower(client, "zr-x", poll_seconds=0.01, out=out)
        follower.start()
        deadline = time.time() + 5
        while client.streams and time.time() < deadline:
            time.sleep(0.01)
        follower.stop(grace=0.2)
        return out.getvalue()

    def test_each_stream_goes_on_right_after_the_last_and_a_new_attempt_says_so(self):
        # A Gateway restart breaks the first stream; the attempt ends after
        # the second; the call moved machines for the third. A stream had
        # replayed the log from where zctl started it, and lines repeated or
        # went missing where they were matched by their text.
        client = RecordStreams([
            [record(b"a1\na2\npart", cursor="10", handle="h1", attempt=0), record(b"", error="the gateway restarted")],
            [record(b"ial\na3\n", cursor="17", handle="h1", attempt=0)],
            [record(b"a1\nb1\n", cursor="6", handle="h2", attempt=1)],
        ])
        # The first attempt is 0: its handle, not its number, says the next
        # is another.
        self.assertEqual(self.follow(client), "a1\na2\npartial\na3\n[zenthros: attempt 1]\na1\nb1\n")
        self.assertEqual(client.afters[0], None)
        self.assertEqual((client.afters[1].handle, client.afters[1].cursor, client.afters[1].partial), ("h1", "10", "part"))
        self.assertEqual((client.afters[2].handle, client.afters[2].cursor, client.afters[2].partial), ("h1", "17", ""))

    def test_a_stream_that_gave_nothing_is_opened_again_from_the_same_place(self):
        client = RecordStreams([
            [record(b"a1\n", cursor="3", handle="h1", attempt=1)],
            [],
            [record(b"a2\n", cursor="6")],
        ])
        self.assertEqual(self.follow(client), "a1\na2\n")
        self.assertEqual([a.cursor for a in client.afters[1:3]], ["3", "3"])

    def test_what_a_stream_never_got_is_said(self):
        client = RecordStreams([
            [record(b"a1\n", cursor="2000003", handle="h1", attempt=1, omitted=2_000_000)],
            [record(b"a9\n", cursor="9000003", gap=6_999_997, gap_reason="freed")],
        ])
        self.assertEqual(self.follow(client), "[zenthros: the first 2.0 MB of this log are not shown]\na1\n"
                                              "[zenthros: 7.0 MB of this log are no longer on the machine]\na9\n")

    def test_stop_waits_for_the_running_stream_not_a_fixed_second(self):
        # The last lines come while the stream is still open: stop() waits
        # for it, and with nothing streaming it has nothing to wait for.
        release, done = threading.Event(), threading.Event()

        class Streaming:
            def __init__(self):
                self.stdout = self._lines()
                self.position = None

            def _lines(self):
                yield "a\n"
                release.wait(5)
                yield "last\n"
                done.set()

            def poll(self):
                return 0 if done.is_set() else None

            def wait(self, timeout=None):
                if not done.wait(timeout):
                    raise subprocess.TimeoutExpired("zctl", timeout)
                return 0

        procs = [Streaming()]

        class Client:
            def follow_logs(self, name, after=None, tail=None):
                return procs.pop(0) if procs else FakeProc([])

        out = io.StringIO()
        follower = remote._LogFollower(Client(), "zr-x", poll_seconds=0.01, out=out)
        follower.start()
        deadline = time.time() + 5
        while out.getvalue() != "a\n" and time.time() < deadline:
            time.sleep(0.01)
        threading.Timer(0.1, release.set).start()
        follower.stop(grace=2)
        self.assertEqual(out.getvalue(), "a\nlast\n")
        started = time.monotonic()
        follower.stop(grace=2)
        self.assertLess(time.monotonic() - started, 0.5)


class FollowedLogTest(unittest.TestCase):
    """call.logs(follow=True): the same streams, until the job ends."""

    def test_it_ends_with_the_job_and_closes_with_its_block(self):
        client = RecordStreams([[record(b"a1\n", cursor="3", handle="h1", attempt=1)], [record(b"a2\n", cursor="6")]])
        ended = iter([False, True])
        with FollowedLog(client, "j", ended=lambda: next(ended), poll=0.01, tail=5) as lines:
            self.assertEqual(list(lines), ["a1\n", "a2\n"])

        streaming = threading.Event()

        class Forever:
            stdout = iter(["x\n"])
            position = None
            terminated = False

            def poll(self):
                return None

            def terminate(self):
                Forever.terminated = True

            def wait(self, timeout=None):
                return 0

        class Client:
            def follow_logs(self, name, after=None, tail=None):
                streaming.set()
                return Forever()

        with FollowedLog(Client(), "j", ended=lambda: False) as lines:
            self.assertEqual(next(iter(lines)), "x\n")
        self.assertTrue(Forever.terminated, "the block's end left the stream open")

    def test_a_job_that_ended_before_its_stream_opened_gives_its_whole_log(self):
        # The stream is refused while the job has no machine yet (409), and
        # a short job has ended by the next look: its log is opened once
        # more, whole now, never left unread.
        class Client:
            opens = 0

            def follow_logs(self, name, after=None, tail=None):
                Client.opens += 1
                if Client.opens == 1:
                    raise errors.TransientError("the job runs on no machine yet")
                return FakeProc(["shouting 7\n"], position="9")

        log = FollowedLog(Client(), "j", ended=lambda: True, poll=0.01)
        self.assertEqual(list(log), ["shouting 7\n"])
        self.assertTrue(log.done)
        self.assertEqual(log.position, "9")


    def test_a_log_its_machine_no_longer_keeps_is_not_asked_again(self):
        # Gone is gone: no stream comes back for it (27).
        class Client:
            opens = 0

            def follow_logs(self, name, after=None, tail=None):
                Client.opens += 1
                raise errors.LogGone("this job's log is no longer kept")

        log = FollowedLog(Client(), "j", ended=lambda: False, poll=0.01)
        self.assertEqual(list(log), [])
        self.assertEqual(Client.opens, 1)
        self.assertFalse(log.done)


class FollowedThenResultTest(unittest.TestCase):
    """call.logs(follow=True), then call.result(): each line once (result()
    printed the whole log again)."""

    def call(self, streams):
        client = RecordStreams(streams)
        client.status = lambda name: SUCCEEDED
        client.wait = lambda *args, **kwargs: SUCCEEDED
        client.job_cost = lambda name: None
        client.reports = lambda name: []
        client.reports_after = lambda name, after=0, wait=0, cut=None: ([], False)
        call = remote.RemoteCall("zr-x", "s3://b/p", handle=remote.call.JobHandle("zr-x", client), client=client,
                                 blob_store=None)
        call._collect = lambda failure: (True, 42)
        return client, call

    def result(self, call):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(call.result(), 42)
        return "".join(line for line in out.getvalue().splitlines(keepends=True) if not line.startswith("✓"))

    def test_a_log_followed_to_its_end_is_not_printed_again(self):
        client, call = self.call([[record(b"one\ntwo\n", cursor="8", handle="h1", attempt=0)]])
        self.assertEqual(list(call.logs(follow=True)), ["one\n", "two\n"])
        self.assertEqual(self.result(call), "")
        self.assertEqual(len(client.afters), 1, "followed again")

    def test_result_goes_on_from_where_a_followed_log_got(self):
        client, call = self.call([[record(b"one\n", cursor="4", handle="h1", attempt=0)],
                                  [record(b"two\n", cursor="8", handle="h1", attempt=0)]])
        with call.logs(follow=True) as lines:
            self.assertEqual(next(iter(lines)), "one\n")
        self.assertEqual(self.result(call), "two\n")
        self.assertEqual(client.afters[-1].cursor, "4")


class UnsavedOutputsTest(unittest.TestCase):
    """A job whose agent could not save all of its outputs folder ends
    Succeeded with OUTPUTS_NOT_SAVED: result() returns its value and says
    which files are not in its output (19)."""

    def test_outputs_its_agent_could_not_save_are_said_and_the_result_stands(self):

        client = FakeJobClient()
        call = remote.RemoteCall("zr-x", "s3://b/calls/zr-x", handle=remote.call.JobHandle("zr-x", client), client=client,
                                 blob_store=None)
        call.handle.last = JobStatus(phase=SUCCEEDED, reasons=[
            {"code": "OUTPUTS_NOT_SAVED", "detail": "plot.png and the files after it are not in s3://b/calls/zr-x: AccessDenied"}])
        said = io.StringIO()
        call._say_unsaved_outputs(out=said)
        self.assertIn("zenthros: zr-x: not all of its outputs are in s3://b/calls/zr-x: plot.png", said.getvalue())
        call.handle.last = JobStatus(phase=SUCCEEDED)
        quiet = io.StringIO()
        call._say_unsaved_outputs(out=quiet)
        self.assertEqual(quiet.getvalue(), "")


class PackTest(unittest.TestCase):
    def tree(self, root):
        Path(root, "pkg").mkdir()
        Path(root, "main.py").write_text("print('main')\n")
        Path(root, "pkg", "mod.py").write_text("X = 1\n")
        Path(root, "params.yaml").write_text("lr: 0.1\n")
        for skipped in (".venv", ".git", "__pycache__", ".ipynb_checkpoints"):
            Path(root, skipped).mkdir()
            Path(root, skipped, "x.py").write_text("skip\n")

    def names(self, packed):
        with tarfile.open(fileobj=io.BytesIO(packed)) as tar:
            return sorted(tar.getnames())

    def test_project_files_without_tool_directories(self):
        # Small files beside the code travel too (SDK-5), but not data
        # (BundleTest); environments, caches and hidden directories do not.
        with tempfile.TemporaryDirectory() as root:
            self.tree(root)
            self.assertEqual(self.names(remote.pack_code(root, ship_sdk=False)), ["main.py", "params.yaml", "pkg/mod.py"])
            shipped = self.names(remote.pack_code(root))
            self.assertIn("main.py", shipped)
            self.assertIn("zenthros/remote/runner.py", shipped)

    def test_same_tree_packs_the_same_bytes(self):
        with tempfile.TemporaryDirectory() as a, tempfile.TemporaryDirectory() as b:
            self.tree(a)
            self.tree(b)
            os.utime(Path(b, "main.py"), (1, 1))
            self.assertEqual(remote.pack_code(a), remote.pack_code(b))

    def test_a_call_with_no_files_ships_the_core_the_wheel_carries(self):
        # Packed on every call, the core was 95 ms of each (2026-12-05): the
        # wheel carries it packed (build_core.py), and an install with no
        # packed core packs it once per process.
        from zenthros.remote import bundle

        self.addCleanup(bundle.core_code.cache_clear)
        with tempfile.TemporaryDirectory() as wheel:
            packed = Path(wheel, *bundle.CORE_DATA)
            packed.parent.mkdir(parents=True)
            packed.write_bytes(b"the wheel's core")
            bundle.core_code.cache_clear()
            with mock.patch.object(bundle, "SDK_DIR", wheel), mock.patch.object(bundle, "pack_core") as pack:
                self.assertEqual(remote.pack_code(None), b"the wheel's core")
            pack.assert_not_called()
        bundle.core_code.cache_clear()
        with tempfile.TemporaryDirectory() as editable, \
                mock.patch.object(bundle, "SDK_DIR", editable), \
                mock.patch.object(bundle, "pack_core", return_value=b"packed here") as pack:
            self.assertEqual([remote.pack_code(None), remote.pack_code(None)], [b"packed here", b"packed here"])
        self.assertEqual(pack.call_count, 1, "packed once per process")

    def test_the_core_packs_as_a_call_with_no_files_ships_it(self):
        # The digest the hub keeps the core by is the one the machine checks:
        # the packed core is the tarball of sdk_files, byte for byte.
        from zenthros.remote import bundle

        bundle.core_code.cache_clear()
        self.addCleanup(bundle.core_code.cache_clear)
        self.assertEqual(remote.pack_code(None), bundle.pack_core())
        with tarfile.open(fileobj=io.BytesIO(bundle.pack_core())) as tar:
            self.assertEqual(sorted(tar.getnames()), sorted(bundle.sdk_files()))

    def test_oversize_tree_is_refused(self):
        with tempfile.TemporaryDirectory() as root:
            Path(root, "big.py").write_bytes(os.urandom(remote.MAX_CODE_BYTES + 1024))
            with self.assertRaises(errors.ValidationError) as caught:
                remote.pack_code(root)
            self.assertIn("code_dir", str(caught.exception))


def names(packed):
    with tarfile.open(fileobj=io.BytesIO(packed)) as tar:
        return sorted(tar.getnames())


def tree(root, files):
    for path, content in files.items():
        Path(root, path).parent.mkdir(parents=True, exist_ok=True)
        Path(root, path).write_bytes(content if isinstance(content, bytes) else content.encode())


class SubmitTest(unittest.TestCase):
    def test_a_refused_submit_leaves_the_existing_call_intact(self):
        # Reusing a name wrote call.pkl over the live job's before the create
        # was refused: the live job then refused its own call as tampered
        # (SDK-6). Each call is stored under its own digest now.
        store = MemoryBlobStore()
        client = ExecutingClient(store)
        with remote.configure(store=STORE, client=client, blob_store=store, on="demo-ml"):
            first = remote.run(double, 1, name="zr-same", code_dir=None)
            with self.assertRaises(errors.Conflict):
                remote.run(double, 2, name="zr-same", code_dir=None)
        self.assertEqual(first.result(stream_logs=False), 2)

    def test_a_name_an_ended_job_holds_is_taken_again(self):
        # The lab named its reruns resumen-r-1..4: a Failed or Cancelled job
        # kept its name (39.3). One that succeeded keeps it, and its result.
        store, said = MemoryBlobStore(), io.StringIO()
        client = ExecutingClient(store)
        with remote.configure(store=STORE, client=client, blob_store=store, on="demo-ml"), contextlib.redirect_stderr(said):
            failed = remote.run(explode, "no", name="zr-again", code_dir=None)
            with self.assertRaises(remote.RemoteError):
                failed.result(stream_logs=False)
            self.assertEqual(remote.run(double, 2, name="zr-again", code_dir=None).result(stream_logs=False), 4)
            remote.run(double, 3, name="zr-cut", code_dir=None).cancel()
            self.assertEqual(remote.run(double, 3, name="zr-cut", code_dir=None).result(stream_logs=False), 6)
            remote.run(double, 1, name="zr-kept", code_dir=None).result(stream_logs=False)
            with self.assertRaises(errors.Conflict):
                remote.run(double, 1, name="zr-kept", code_dir=None)
        self.assertIn("job zr-again ended failed: deleted, to send this one by its name", said.getvalue())
        self.assertIn("job zr-cut ended cancelled", said.getvalue())


class BundleTest(unittest.TestCase):
    def test_command_carries_its_scripts_and_configs(self):
        # Only .py files travelled: run(["bash", "run.sh"]) or --config
        # conf.yaml found nothing on the machine (SDK-5).
        with tempfile.TemporaryDirectory() as project:
            tree(project, {"prep.py": "print(1)\n", "run.sh": "python prep.py\n", "conf/train.yaml": "lr: 0.1\n",
                           "big.bin": b"\0" * (remote.bundle.MAX_FILE_BYTES + 1)})
            self.assertEqual(names(remote.pack_code(project, ship_sdk=False)),
                             ["conf/train.yaml", "prep.py", "run.sh"])

    def test_ignored_files_and_data_stay_home(self):
        # No exclusion file: data/ was walked on every run, and a .py with
        # credentials went into the job (SDK-9).
        with tempfile.TemporaryDirectory() as project:
            tree(project, {
                "train.py": "", "pkg/__init__.py": "", "pkg/data/__init__.py": "", "pkg/data/load.py": "",
                "local_settings.py": "TOKEN = 'x'\n", "secrets/key.py": "", "model.ckpt": "w",
                "data/raw/gen_cache.py": "", "notes/scratch.py": "",
                ".gitignore": "local_settings.py\n*.ckpt\n",
                ".zenthrosignore": "# not for the machine\nsecrets/\nnotes/\n",
            })
            self.assertEqual(names(remote.pack_code(project, ship_sdk=False)),
                             ["pkg/__init__.py", "pkg/data/__init__.py", "pkg/data/load.py", "train.py"])


    def test_notebooks_and_data_stay_home_unless_named(self):
        # A notebook's function travels pickled, and data goes by upload=:
        # code_dir="." of a notebook's folder carried the notebook and its
        # outputs (observaciones P17, P20). Configs and scripts still go.
        with tempfile.TemporaryDirectory() as project:
            tree(project, {"train.py": "", "analisis.ipynb": "{}", "salidas/x.csv": "a,b\n", "salidas/model.pkl": "p",
                           "fig.png": "p", "conf/train.yaml": "lr: 0.1\n", "run.sh": "python train.py\n"})
            self.assertEqual(names(remote.pack_code(project, ship_sdk=False)), ["conf/train.yaml", "run.sh", "train.py"])
            tree(project, {".zenthrosignore": "!salidas/x.csv\n"})
            self.assertEqual(names(remote.pack_code(project, ship_sdk=False)),
                             ["conf/train.yaml", "run.sh", "salidas/x.csv", "train.py"])

    def test_a_folder_that_is_no_project_is_refused_at_once(self):
        # A home folder: the walk of the whole disk said nothing for minutes.
        with tempfile.TemporaryDirectory() as home, mock.patch.object(bundle, "MAX_FILES", 2):
            tree(home, {f"p{i}/x.py": "" for i in range(9)})
            looked = []
            real = os.path.isfile
            with mock.patch.object(os.path, "isfile", lambda path: looked.append(path) or real(path)), \
                    self.assertRaisesRegex(errors.ValidationError, "over 2 files.*code_dir="):
                bundle.project_files(home)
            self.assertLess(len([p for p in looked if p.endswith("x.py")]), 9)
            self.assertEqual(bundle.project_files(""), {})

    def test_a_call_says_once_what_it_left_out(self):
        with tempfile.TemporaryDirectory() as project:
            tree(project, {"train.py": "", "analisis.ipynb": "{}", "salidas/x.csv": "a,b\n", ".gitignore": "*.log\n",
                           "run.log": "x"})
            store = MemoryBlobStore()
            client = ExecutingClient(store)
            said = io.StringIO()
            with remote.configure(store=STORE, client=client, blob_store=store, on="demo-ml"), \
                    contextlib.redirect_stderr(said):
                remote.run(double, 1, code_dir=project)
                remote.run(double, 2, code_dir=project)
        lines = [line for line in said.getvalue().splitlines() if "left out" in line]
        self.assertEqual(lines, ["zenthros: double: left out of the code: analisis.ipynb, salidas/x.csv "
                                 "(notebooks and data; !NAME in .zenthrosignore sends one)"])

    def test_credentials_stay_home_unless_named(self):
        # A small file travels now (SDK-5): a demo.env or a key would too.
        with tempfile.TemporaryDirectory() as project:
            tree(project, {"train.py": "", "demo.env": "TOKEN=x\n", "deploy.key": "k", "conf/kubeconfig": "k",
                           "keep.env": "PUBLIC=1\n", ".zenthrosignore": "!keep.env\n"})
            self.assertEqual(names(remote.pack_code(project, ship_sdk=False)), ["keep.env", "train.py"])

    def test_cloud_credentials_stay_home(self):
        with tempfile.TemporaryDirectory() as project:
            tree(project, {"train.py": "", "prod.tfvars": "k", "infra/terraform.tfstate": "k",
                           "gcp-credentials.json": "{}", "conf/my-service-account.json": "{}",
                           "conf/params.json": "{}"})
            self.assertEqual(names(remote.pack_code(project, ship_sdk=False)), ["conf/params.json", "train.py"])

    def test_an_ignore_file_in_a_folder_applies_to_that_folder(self):
        # As git reads them: a folder's .gitignore names that folder's files,
        # and a pattern with a slash is anchored to the folder it is in.
        with tempfile.TemporaryDirectory() as project:
            tree(project, {"train.py": "", "app/main.py": "", "app/secrets.json": "{}", "app/out/x.py": "",
                           "app/.gitignore": "secrets.json\n/out/\n", "lib/out/keep.py": "", "lib/gen/gen.py": "",
                           "lib/secrets.json": "{}", "build.py": "", "pkg/build.py": "",
                           ".gitignore": "/build.py\n**/gen.py\n"})
            self.assertEqual(names(remote.pack_code(project, ship_sdk=False)),
                             ["app/main.py", "lib/out/keep.py", "lib/secrets.json", "pkg/build.py", "train.py"])


class LoadedPackagesTest(unittest.TestCase):
    def test_the_installed_distributions_are_read_once_per_process(self):
        # Reading them took 150-400 ms, on every run() and every part of a map.
        from importlib import metadata

        remote.bundle._owners.cache_clear()
        self.addCleanup(remote.bundle._owners.cache_clear)
        with mock.patch.object(metadata, "packages_distributions",
                               wraps=metadata.packages_distributions) as scanned:
            first = remote.bundle.loaded_packages()
            self.assertEqual(remote.bundle.loaded_packages(), first)
        self.assertEqual(scanned.call_count, 1)
        # Loaded, and the SDK's own: the runner's packages carry it (sdk_distributions).
        self.assertNotIn("cloudpickle", first)


class LogTailTest(unittest.TestCase):
    def test_failed_command_shows_the_end_of_a_long_log(self):
        # The log was cut to 256 KiB from its start and then its "last 30
        # lines" taken: the real error, at the end, never showed (SDK-10).
        # The API takes the last lines now.
        api = FakeAPI()
        self.addCleanup(api.close)
        log = ("noise " * 20 + "\n") * 29 + "THE REAL ERROR\n"
        api.routes[("GET", "/v1/workspaces/risk/jobs/j/logs")] = (200, record(log.encode(), cursor="9", omitted=900_000))
        client = HTTPJobClient(api.url, "risk", "t")
        tail = client.logs("j", tail=30)
        self.assertTrue(tail.endswith("THE REAL ERROR\n"), tail[-100:])
        self.assertTrue(tail.startswith("[zenthros: the first 900.0 KB of this log are not shown]\n"), tail[:100])
        query = api.requests[-1]["path"].split("?", 1)[-1]
        self.assertIn("tail=30", query)


if __name__ == "__main__":
    unittest.main()
