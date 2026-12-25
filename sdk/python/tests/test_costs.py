# SPDX-License-Identifier: Apache-2.0

"""What each thing a person does costs, counted: bytes sent, bytes brought,
bytes a machine reads from the store, copies the hub keeps, files opened here
and files left on the machine.

Two rules hold for every row of the table (ROWS):

  again   doing the same thing twice: the second time moves only what is new
          (its answer, and a call's own few KB);
  many    with four times as many tasks, each task costs the same.

A name of the public API is in a row (covers) or in FREE with the reason it
needs none: a new one with neither fails here. A row is one function that
does the thing; its Hub counts.
"""

import base64
import contextlib
import io
import json
import os
import random
import subprocess
import sys
import tarfile
import tempfile
import unittest
from unittest import mock

import zenthros
from zenthros import remote
from zenthros.core.storage import MemoryBlobStore
from zenthros.jobs import http
from zenthros.jobs import spec as S
from zenthros.jobs.fake import FakeJobClient
from zenthros.pipeline import Pipeline
from zenthros.remote import runner

from support import machine_side, own_caches
from test_cache import _placed
from test_remote import ExecutingClient

STORE = "s3://hub-bucket/acme"
KIB, MIB = 1 << 10, 1 << 20
# What a call may move whatever it does: itself, its report, its job.
OWN = 64 * KIB
SENT, BROUGHT, READ, KEPT, OPENED, LEFT = \
    "sent by this computer", "brought to this computer", "read by the machine", "kept by the hub", \
    "opened here", "left on the machine"

_open_under = {}


def _on_open(event, args):
    if event == "open" and _open_under and isinstance(args[0], str) and (args[1] or "r").startswith("r"):
        for folder, meter in list(_open_under.items()):
            if args[0].startswith(folder):
                with contextlib.suppress(OSError):
                    meter.add(OPENED, os.path.getsize(args[0]))


sys.addaudithook(_on_open)


class Meter:
    def __init__(self):
        self.cost = {}

    def add(self, what, size):
        self.cost[what] = self.cost.get(what, 0) + size

    def take(self):
        cost, self.cost = self.cost, {}
        return cost


class Side(MemoryBlobStore):
    """The bucket as one side sees it: what it puts and gets is counted as
    that side's."""

    def __init__(self, data, written, meter, puts, gets):
        super().__init__()
        self.data, self.written, self.meter, self.puts, self.gets = data, written, meter, puts, gets

    def put(self, uri, payload):
        self.meter.add(self.puts, len(payload))
        return super().put(uri, payload)

    def get(self, uri):
        found = super().get(uri)
        self.meter.add(self.gets, len(found))
        return found

    def part(self, uri, start, size):
        found = super().get(uri)[start:start + size]
        self.meter.add(self.gets, len(found))
        return found

    def where(self, uri):
        return (id(self.data), uri)


def _joined(*parts):
    """A job's code as its machine unpacks it: the core, then its own files."""
    out = io.BytesIO()
    with tarfile.open(fileobj=out, mode="w:gz") as tar:
        for part in filter(None, parts):
            with tarfile.open(fileobj=io.BytesIO(part)) as old:
                for member in old.getmembers():
                    tar.addfile(member, old.extractfile(member))
    return out.getvalue()


class Hub(ExecutingClient):
    """A hub, its bucket (or none) and a machine that runs each call, all
    counting into meter."""

    def __init__(self, home, bucket=True):
        self.meter = Meter()
        data, written = {}, {}
        here = Side(data, written, self.meter, SENT, BROUGHT)
        super().__init__(here)
        self.here = here
        self.machine_store = Side(data, written, self.meter, "written by the machine", READ) if bucket else None
        self.store = STORE if bucket else ""
        self.bundles = set()
        self.home = home
        self.disk = os.path.join(home, "machine")
        os.makedirs(self.disk, exist_ok=True)

    def takes_parts(self, code):
        return http._by_parts(code)

    def submit(self, spec):
        code = spec.code if self.takes_parts(spec.code) else None
        whole = spec.spec.workload.template.source
        if code is not None:
            spec.spec.workload.template.source = None  # it goes in parts, below
        self.meter.add(SENT, len(json.dumps(spec.to_manifest())))
        spec.spec.workload.template.source = whole
        if code is not None:
            by_name = [part for part in (code.base, code.project, code.files) if part]
            for part in [*by_name, *([code.overlay] if code.overlay else [])]:
                name = http.bundle_name(part)
                if part not in by_name or name not in self.bundles:
                    self.meter.add(SENT, len(part) * 4 // 3)
                # The hub keeps a large part by its digest, and leaves a
                # small one in the job.
                if name not in self.bundles and (part in by_name or len(part) >= http.MIN_INLINE_BYTES * 3 // 4):
                    self.bundles.add(name)
                    self.meter.add(KEPT, len(part))
            whole = base64.b64encode(_joined(*by_name, code.overlay)).decode()
            spec.spec.workload.template.source = S.Source(inline=whole)
        return FakeJobClient.submit(self, spec)

    def reports(self, job_id=None):
        found = super().reports(job_id)
        self.meter.add(BROUGHT, sum(len(json.dumps(view.payload)) for view in found))
        return found

    def wait(self, *args, **kwargs):
        with mock.patch.object(tempfile, "tempdir", self.disk):
            return super().wait(*args, **kwargs)

    def left(self):
        return sum(os.path.getsize(os.path.join(top, name)) for folder in (self.disk, os.environ["ZENTHROS_ENV_CACHE"])
                   for top, _, names in os.walk(folder) for name in names)


ROWS = {}


def row(*covers, bucket=True, many=False, again=None):
    """A row of the table: a function of (hub, n) that returns the thing to do,
    as a function of nothing. covers: the public names it stands for; many: n
    is how many tasks it has; again: what the second time may cost beyond
    OWN, by what is counted, with its reason in the row."""
    def put(make):
        ROWS[make.__name__] = (make, covers, bucket, many, again or {})
        return make
    return put


def noise(size, seed=0):
    """size bytes that do not compress."""
    return random.Random(seed).randbytes(size)


def weigh(*values):
    return sum(len(value) for value in values)


def weigh_file(path):
    if os.path.isdir(path):
        return sum(os.path.getsize(os.path.join(path, name)) for name in os.listdir(path))
    return os.path.getsize(path)


class Painter:
    def __init__(self, weights):
        self.weights = weights

    def weigh(self, more):
        return len(self.weights) + more


def make_large(size):
    return noise(size)


def pass_on(value):
    return value + b"."


def _file(hub, name, size):
    path = os.path.join(hub.home, "data", name)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as handle:
        handle.write(noise(size, name))
    return path


def _project(hub, files=40):
    """A project of files modules, 5 KB each."""
    folder = os.path.join(hub.home, "project")
    os.makedirs(folder, exist_ok=True)
    for number in range(files):
        with open(os.path.join(folder, f"module_{number}.py"), "w", encoding="utf-8") as handle:
            handle.write(f"# {noise(2500, number).hex()}\n")
    return folder


@row("run", "cloud", "CloudFunction", "RemoteCall", "get")
def a_call_with_a_large_argument(hub, _):
    weight = noise(3 * MIB)
    return lambda: remote.run(weigh, weight, code_dir=None).result(stream_logs=False)


@row("run", again={OPENED: MIB})  # of a set of files, ALWAYS_READ_BYTES are read every time
def a_call_with_a_folder_sent(hub, _):
    for number in range(4):
        _file(hub, f"folder/{number}", 500 * KIB)
    folder = os.path.join(hub.home, "data", "folder")
    return lambda: remote.run(weigh_file, folder, upload=True, code_dir=None).result(stream_logs=False)


@row("run")
def a_call_with_a_file_sent(hub, _):
    path = _file(hub, "video", 2 * MIB)
    return lambda: remote.run(weigh_file, path, upload=True, code_dir=None).result(stream_logs=False)


@row("run", "cloud")
def a_call_with_its_project(hub, _):
    folder = _project(hub)
    return lambda: remote.run(weigh, b"x", code_dir=folder).result(stream_logs=False)


@row("run", "cloud", bucket=False)
def a_call_with_its_project_and_no_bucket(hub, _):
    folder = _project(hub)
    return lambda: remote.run(weigh, b"x", code_dir=folder).result(stream_logs=False)


@row("run", "cloud", bucket=False, again={OPENED: 360 * KIB, SENT: 160 * KIB, KEPT: 120 * KIB, LEFT: 120 * KIB})  # the project, not the core
def a_call_after_an_edit_and_no_bucket(hub, _):
    folder, edits = _project(hub), iter(range(9))

    def call():
        with open(os.path.join(folder, "module_0.py"), "w", encoding="utf-8") as handle:
            handle.write(f"EDITS = {next(edits)}\n")
        return remote.run(weigh, b"x", code_dir=folder).result(stream_logs=False)
    return call


@row("run")
def a_command_and_its_folder(hub, _):
    folder = _project(hub)
    return lambda: remote.run(["true"], code_dir=folder)


@row("run", "cloud")
def a_class_made_with_a_large_value(hub, _):  # noqa: ARG001
    painter = remote.cloud(code_dir=None)(Painter)(noise(2 * MIB))
    return lambda: painter.weigh.remote(1)


@row("run")
def a_command_with_its_project(hub, _):
    folder = _project(hub)
    git = ["git", "-C", folder, "-c", "user.name=me", "-c", "user.email=me@example.com"]
    for words in (["init", "-q"], ["add", "."], ["commit", "-qm", "all"]):
        subprocess.run([*git, *words], check=True)
    return lambda: remote.run(["true"], snapshot=True, code_dir=folder)


@row("run", again={BROUGHT: 2 * MIB})
def a_call_with_a_large_answer(hub, _):  # noqa: ARG001 - its answer is what the second time brings
    return lambda: remote.run(make_large, 2 * MIB, code_dir=None).result(stream_logs=False)


@row("map", "grid", many=True)
def a_map_of_large_items(hub, n):  # noqa: ARG001
    items = [noise(200 * KIB, number) for number in range(n)]
    return lambda: remote.map(weigh, items, code_dir=None).result(stream_logs=False)


@row("map", "cloud", many=True)
def a_map_with_a_large_shared_value(hub, n):  # noqa: ARG001
    shared = {"model": noise(2 * MIB)}
    fn = remote.cloud(code_dir=None)(_shared_weight)
    return lambda: fn.map([{"of": number} for number in range(n)], shared=shared).result(stream_logs=False)


@row("map", many=True)
def a_map_over_one_file_sent(hub, n):
    path = _file(hub, "table", 2 * MIB)
    fn = remote.cloud(code_dir=None, upload=True)(_shared_file)
    return lambda: fn.map([{"of": number} for number in range(n)], shared={"path": path}).result(stream_logs=False)


def _shared_weight(model, of):
    return len(model) + of


def _shared_file(path, of):
    return os.path.getsize(path) + of


def _steps():
    return Pipeline([("make", make_large), ("middle", pass_on), ("weigh", weigh)], name="costs")


@row("Pipeline", again={READ: 4 * MIB})
def a_pipeline_whose_steps_pass_large_values(hub, _):  # noqa: ARG001 - each step after the first reads the last one's new answer
    return lambda: _steps().run(2 * MIB, code_dir=None).result()


@row("Pipeline", "cache")
def a_pipeline_that_reuses_its_steps(hub, _):  # noqa: ARG001
    return lambda: _steps().run(2 * MIB, code_dir=None, cache=True).result()


# The public names that move nothing a person repeats, by why.
FREE = {
    **dict.fromkeys(("CheckpointPolicy", "JobFailed", "JobEnv", "RemoteError", "ZenthrosError", "Secret", "Logs", "Machine",
                     "Artifact", "parquet", "preemption"), "a value, an error or a word: it does nothing"),
    **dict.fromkeys(("accounts", "add_account", "remove_account", "attach", "create", "delete", "install", "login", "logout",
                     "set_store", "configure", "LocalBackend"), "done once, by hand: what it asks is in its own tests"),
    **dict.fromkeys(("offers", "targets", "session", "workspace"), "one question to the hub: TheHubsAnswers in test_costs_of_the_hub.py"),
    "spend": "one question to the hub: test_spend.py",
    **dict.fromkeys(("report", "progress", "Reporter"), "one report, its own size: test_report.py"),
    **dict.fromkeys(("children", "spawn"), "inside a job, one request each: test_fanout.py"),
    "serve": "one job that stays: its calls go to its URL",
    "services": "a listing: test_costs_of_the_hub.py",
    "transcript": "prints what this process keeps",
    "last_failure": "reads this computer's own record",
    "files": "moves what you name, when you name it",
    "gather": "its calls' results: test_costs_of_the_hub.py",
    **dict.fromkeys(("Checkpointer", "Task", "phase"), "saves what changed: LeftByACheckpoint"),
}


@machine_side
class Costs(unittest.TestCase):
    def setUp(self):
        own_caches()

    @contextlib.contextmanager
    def world(self, bucket):
        with tempfile.TemporaryDirectory() as home, \
                mock.patch.dict(os.environ, {"ZENTHROS_CONFIG": f"{home}/config", "ZENTHROS_ENV_CACHE": f"{home}/cache"}), \
                mock.patch("zenthros.machines.place", return_value=_placed("demo")), \
                mock.patch("zenthros.pipeline._runs_folder", lambda name: _folder(home, name)):
            os.environ.pop("ZENTHROS_JOB_ID", None)
            os.mkdir(f"{home}/cache")
            hub = Hub(home, bucket)
            own = runner.store_for
            placed = mock.patch.object(runner, "store_for", lambda uri="": hub.machine_store if str(uri).startswith(STORE) else own(uri))
            placed.start()
            self.addCleanup(placed.stop)
            with remote.configure(store="", client=hub, blob_store=hub.here if bucket else None, on="demo"), \
                    mock.patch("zenthros.identity.ALWAYS_READ_BYTES", MIB), \
                    mock.patch("zenthros.identity.RECENT_NS", 0):  # what a row writes was there long ago
                _open_under[os.path.join(home, "project")] = _open_under[os.path.join(home, "data")] = hub.meter
                try:
                    yield hub
                finally:
                    _open_under.clear()

    def test_the_second_time_moves_only_what_is_new(self):
        for name, (make, _, bucket, _, again) in ROWS.items():
            with self.subTest(name), self.world(bucket) as hub:
                do = make(hub, 4)
                do()
                before = hub.left()
                hub.meter.take()
                do()
                cost = {**hub.meter.take(), LEFT: hub.left() - before}
                over = {what: size for what, size in cost.items()
                        if what != "written by the machine" and size > OWN + again.get(what, 0)}
                self.assertEqual(over, {}, f"{name}, done again: {_said(over)}")

    def test_a_process_that_calls_all_day_with_no_bucket_keeps_one_project(self):
        from zenthros.remote import bundle

        make, *_ = ROWS["a_call_after_an_edit_and_no_bucket"]
        with self.world(bucket=False) as hub:
            call = make(hub, 1)
            kept = []
            for _ in range(4):
                call()
                kept.append((len(bundle._STORED), len(bundle._PACKED)))
        self.assertEqual(kept[1:], kept[:1] * 3)

    def test_a_task_costs_the_same_however_many_there_are(self):
        for name, (make, _, bucket, many, _) in ROWS.items():
            if not many:
                continue
            cost = {}
            for tasks in (4, 16):
                with self.world(bucket) as hub:
                    make(hub, tasks)()
                    cost[tasks] = hub.meter.take()
            with self.subTest(name):
                grew = {what: size // 16 for what, size in cost[16].items()
                        if size / 16 > cost[4].get(what, 0) / 4 * 1.1 + 4 * KIB}
                self.assertEqual(grew, {}, f"{name}: a task of 16 costs {_said(grew)}, "
                                           f"one of 4 {_said({what: cost[4].get(what, 0) // 4 for what in grew})}")

    def test_every_public_name_has_a_row_or_its_reason(self):
        covered = {name for _, covers, *_ in ROWS.values() for name in covers}
        self.assertEqual(sorted(set(zenthros.__all__) - covered - set(FREE)), [],
                         "write its row (what it moves the second time, and with many), or its reason in FREE")
        self.assertEqual(sorted((covered | set(FREE)) - set(zenthros.__all__)), [], "names the API no longer has")


@machine_side
class LeftByACheckpoint(unittest.TestCase):
    def left(self, end):
        """What a job that read a checkpoint's file back leaves in the
        machine's temporary folder, its process ended by end."""
        with tempfile.TemporaryDirectory() as home:
            ran = subprocess.run([sys.executable, "-c", _READS_IT_BACK + end, str(MIB)], cwd=home, capture_output=True, text=True,
                                 env={**os.environ, "TMPDIR": home, "PYTHONPATH": os.pathsep.join(sys.path)}, check=False)
            self.assertIn("brought", ran.stdout, ran.stderr)
            return sorted(name for name in os.listdir(home) if name.startswith("zenthros-"))

    def test_a_file_read_back_from_a_checkpoint_goes_with_its_job(self):
        self.assertEqual(self.left(""), [], "nothing else removes it")
        self.assertEqual(self.left("raise SystemExit(1)"), [], "its job failed")

    def test_nor_does_a_process_that_serves_one_job_after_another_keep_it(self):
        self.assertEqual(self.left("from zenthros.core.checkpoint import forget_acked; forget_acked(); os._exit(0)"), [])


_READS_IT_BACK = """
import os, sys
from support import job
from zenthros.core.checkpoint import Checkpointer
from zenthros.core.storage import MemoryBlobStore
with job(MemoryBlobStore()):
    Checkpointer("train").save({"epoch": 1}, files={"weights": b"w" * int(sys.argv[1])})
    path = Checkpointer("train").file_path("weights")
    assert os.path.getsize(path) == int(sys.argv[1])
print("brought", flush=True)
"""


def _folder(home, name):
    from pathlib import Path

    return Path(home) / "pipelines" / name


def _said(cost):
    return ", ".join(f"{size / MIB:.1f} MiB {what}" for what, size in cost.items()) or "nothing"


if __name__ == "__main__":
    unittest.main()
