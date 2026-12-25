# SPDX-License-Identifier: Apache-2.0

"""What a call that gave its value before its job ended says once it ends.

result() returns as soon as the hub holds the call's results saved, before
its process exits. A function that left threads running keeps that process,
and its machine, busy: the hub says so on the job (its ThreadsLeft
condition), and this says it at the session's next call. One thread of the
process watches those jobs end, on its own connection to the hub; a job that
ends as it should is forgotten."""

import queue
import sys
import threading
import time

from zenthros import errors
from zenthros.jobs.handle import TERMINAL_PHASES

# The job's condition that names the threads its function left running.
THREADS_LEFT = "ThreadsLeft"
# How long one ask waits for a watched job to change, and how long a job is
# watched in all: the runner names its threads 5 s after the function
# returned, and a process that takes longer to exit is not what this says.
ASK_SECONDS = 10
WATCH_SECONDS = 120

_jobs = queue.Queue()
_said = []
_lock = threading.Lock()
_watcher = None


def watch(client, name):
    """Watch name's job end, from this process's one watching thread."""
    global _watcher
    _jobs.put((client, name, time.monotonic() + WATCH_SECONDS))
    with _lock:
        if _watcher is None or not _watcher.is_alive():
            _watcher = threading.Thread(target=_watch, name="zenthros-ending", daemon=True)
            _watcher.start()


def say(out=None):
    """Print what the watched jobs said since the last time, once each."""
    with _lock:
        said, _said[:] = list(_said), []
    for line in said:
        print(line, file=out or sys.stderr, flush=True)


def threads_left(status):
    """The words of status's ThreadsLeft condition ("1 thread left: name"), or ""."""
    for condition in status.conditions or []:
        if condition.get("type") == THREADS_LEFT and condition.get("status") == "True":
            return condition.get("message") or ""
    return ""


def note(name, threads):
    return (f"zenthros: your call {name} gave its value, but its process is still running ({threads}). "
            f"To stop it: zenthros cancel {name}")


def _watch():
    while True:
        client, name, until = _jobs.get()
        seen = []
        try:
            client.wait(name, timeout=ASK_SECONDS, on_status=seen.append, until=threads_left)
        except errors.WaitTimeout:
            if time.monotonic() < until:
                _jobs.put((client, name, until))
            continue
        except (errors.ZenthrosError, OSError):
            # Its end, failed or gone, is not what this says.
            continue
        # Said only of a job still running: one cancelled since keeps its
        # condition, and nothing runs.
        threads = threads_left(seen[-1]) if seen and seen[-1].phase not in TERMINAL_PHASES else ""
        if threads:
            with _lock:
                _said.append(note(name, threads))
