# SPDX-License-Identifier: Apache-2.0

"""The call's format, which the caller writes and the runner reads: its
names in the store and in the job's env, its result's report, and a call
passed as another's argument (Upstream). The runner loads this, not the
caller's side (call.py), which loads the job clients."""

import hashlib
import json
import os
import pickle
import re

from zenthros import errors
from zenthros.remote import payload

FORMAT = 2
CALL_OBJECT = re.compile(r"call-[0-9a-f]{16}\.pkl")
# A call that went through the hub keeps its call in its job, not in the store:
# this empty object, named by the call's digest, marks its folder there
# instead (JobEnv.call_mark), before the first thing the call writes in it (a
# result too big for its report, a checkpoint). ws.clean knows a call's folder
# by either; a result alone is no call's (an upload may hold one).
HUB_CALL_OBJECT = re.compile(r"call-[0-9a-f]{16}\.hub")
RESULT = "result.pkl"
RESULTS = "results"
_MAP_RESULT = re.compile(rf"{RESULTS}/\d+\.pkl")
CALL_KIND, MAP_KIND, COMMAND_KIND = "call", "map", "command"
# The SHA-256 of the call as the caller wrote it, in the job's spec: only who
# may edit the job's spec can change it.
CALL_SHA256_ENV = "ZENTHROS_CALL_SHA256"
# A snapshot's command leaves its output here among its outputs: the log channel
# ends with the machine.
OUTPUT_LOG = "zenthros-output.log"
# What the runner needs to read the call and unpickle it, as requirements
# (cloudpickle at the caller's version, the store's client): installed where
# it runs when the machine lacks them (a slim image, a bare VM's Python).
RUNNER_PACKAGES_ENV = "ZENTHROS_RUNNER_PACKAGES"
# The caller's Python minor, beside RUNNER_PACKAGES_ENV: a machine's agent
# that runs the job in an image prepares the runner's packages for it while
# the image comes down.
RUNNER_PYTHON_ENV = "ZENTHROS_RUNNER_PYTHON"
# Where that agent put them, read-only in the job's container.
RUNNER_SITE_ENV = "ZENTHROS_RUNNER_SITE"
# The class a call is to, when it is to one: a machine that keeps classes loaded
# ends every other before the job starts.
KEPT_ENV = "ZENTHROS_KEPT"
# The report payload key under which the runner gives a result's {uri,
# sha256}, from a producer of its own per attempt and item.
RESULT_REPORT = "zenthros.result"
# In that report, of a large value: its record, with the value's SHA-256 in its
# place.
BRIEF_KEY = "brief"
RESULT_PRODUCER = "zenthros-result"
# The report under which the runner names the threads its function left
# running after it returned ({threads: [name, ...]}): the hub says them on the
# job (its ThreadsLeft condition), for zenthros jobs and the caller's next call.
THREADS_REPORT = "zenthros.threads"
THREADS_PRODUCER = "zenthros-threads"
# Upstream job name -> results_pin of its results, set by the controller from
# the upstreams' status when the job's dependencies were met.
UPSTREAM_RESULTS_ENV = "ZENTHROS_UPSTREAM_RESULTS"

# What the runner's process ends with: a function that raised, or a Python
# that is not the caller's (each with a result that says so); a run another
# replaced, or a call that is not the one sent (with none).
EXIT_ERROR = 1
EXIT_MISMATCH = 3
EXIT_SUPERSEDED = 4
EXIT_TAMPERED = 5


def results_pin(digests):
    """One digest for a job's results, from (uri, sha256) pairs: SHA-256 over
    the latest digest of each URI, sorted by URI, as "uri sha256\\n" lines.
    The controller pins the same (resultdigest.Pin)."""
    latest = dict(digests)
    lines = "".join(f"{uri} {latest[uri]}\n" for uri in sorted(latest))
    return hashlib.sha256(lines.encode()).hexdigest()


def _upstream_pins():
    try:
        pins = json.loads(os.environ.get(UPSTREAM_RESULTS_ENV) or "{}")
    except ValueError:
        return {}
    return pins if isinstance(pins, dict) else {}


class RemoteError(errors.ZenthrosError, RuntimeError):
    """Your code failed on the machine: the function raised (__cause__ is its
    exception, remote_traceback what the machine printed), or the command
    exited non-zero (the message ends with its last log lines).

    A failure of the platform instead (the image, a quota, the machine lost
    past its retries) is errors.JobFailed, with the controller's reason."""

    def __init__(self, message, remote_type="", remote_traceback="", job="", reason=""):
        super().__init__(message)
        self.remote_type = remote_type
        self.remote_traceback = remote_traceback
        self.job = job
        # A code the runner gave it (OUTPUT_CONTRACT), or "".
        self.reason = reason


class Upstream:
    """A RemoteCall inside another call's arguments. The machine swaps it for
    the call's result before the function runs."""

    def __init__(self, name, prefix, kind, count=0, by_hub=False):
        self.name, self.prefix, self.kind, self.count = name, prefix, kind, count
        # Its result may have come back in its report, not the store: the
        # hub gives it (carried.SMALL_BYTES).
        self.by_hub = by_hub

    def __repr__(self):
        return f"Upstream({self.name!r})"

    def value(self, store):
        if self.kind == COMMAND_KIND:
            return self.prefix
        if self.kind == MAP_KIND:
            uris = [f"{self.prefix}/{RESULTS}/{i}.pkl" for i in range(self.count)]
        else:
            uris = [f"{self.prefix}/{RESULT}"]
        raws = self._verified(store, uris)
        values = [self._read(uri, raws[uri]) for uri in uris]
        return values if self.kind == MAP_KIND else values[0]

    def _verified(self, store, uris):
        """The bytes at each uri, once they hash to the pin the controller
        set from the upstream's status. The store is not the upstream's to
        vouch for: anyone who may write there could run code here."""
        raws = {}
        for uri in uris:
            raw = self._from_the_hub(uri) if self.by_hub else None
            try:
                raws[uri] = raw if raw is not None else store.get(uri)
            except FileNotFoundError:
                raise RemoteError(f"upstream {self.name} has no result at {uri}", job=self.name) from None
        pinned = _upstream_pins().get(self.name)
        if not pinned:
            raise RemoteError(f"refusing to unpickle upstream {self.name}'s result: the controller pinned no "
                              f"SHA-256 for it in {UPSTREAM_RESULTS_ENV} (the upstream reported none, or the "
                              "control plane predates the check)", job=self.name)
        if results_pin((uri, hashlib.sha256(raw).hexdigest()) for uri, raw in raws.items()) != pinned:
            raise RemoteError(f"refusing to unpickle upstream {self.name}'s result: it is not what the upstream "
                              "reported (written over in the store after it ran); whoever wrote it could run "
                              "code here", job=self.name)
        return raws

    def _from_the_hub(self, uri):
        """The result at uri as the upstream's report brought it, asked of
        the hub through this job's agent; None when it is in the store."""
        from zenthros.core.agent import AgentClient
        from zenthros.core.env import JobEnv

        return AgentClient().upstream_result(JobEnv.current().job_id, self.name, uri)

    def _read(self, uri, raw):
        record = payload.load(raw)
        if not record.get("ok"):
            raise RemoteError(f"upstream {self.name} failed: {record.get('type')}: {record.get('message')}",
                              remote_type=record.get("type", ""), job=self.name)
        return pickle.loads(record["value"])


def is_output(key):
    """Whether key, a path inside a call's folder, is an output of its job: all
    the folder holds but the call, its result and its checkpoints. The folder is
    $ZENTHROS_DATA_OUTPUT, so a job can name a file anything: only the exact
    names the SDK writes are the SDK's."""
    from zenthros.core import checkpoint

    return not (is_call_object(key) or key == RESULT or _MAP_RESULT.fullmatch(key) or checkpoint.is_object(key))


def is_call_object(key):
    """Whether key, a path inside a folder of the store, is what makes the
    folder a call's: the call, or the mark of one that went through the hub."""
    return bool(CALL_OBJECT.fullmatch(key) or HUB_CALL_OBJECT.fullmatch(key))


def hub_call_object(digest):
    """The name of the mark a call that went through the hub leaves in its
    folder, from its call's SHA-256."""
    return f"call-{digest[:16]}.hub"
