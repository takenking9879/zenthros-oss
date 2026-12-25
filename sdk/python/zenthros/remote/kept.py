# SPDX-License-Identifier: Apache-2.0

"""A class that stays loaded between its calls, on the machine that runs them.

A call to a method of an @zenthros.cloud class is a job as any other: its
runner checks it, prepares its packages and unpacks its code. Then, instead of
running it, it hands it to a process its agent keeps between jobs (POST
/v1/kept-class), where the class was loaded by the first call:

    runner  →  the call, its environment and folder
    process →  whether it takes it, its output, then the code its job ends with

The process, and whatever the class started (a server, say), writes to a file
of its own, which outlives every job, and the runner copies on its job's log
what is written while its call runs. The process stores the result as the
runner does. What stays for the next call is the object (what the class put in
self) and the modules it imported; the environment and the folder are each
call's own.

The process ends, and the next call loads the class again, when something the
load read changed (Held.refuses), when a call is cancelled or runs out of time
(its runner goes, and Python cannot stop a function midway), when no call
comes for the class's idle, and when its agent ends it for another job. Where
no agent keeps classes (a job of a Kubernetes cluster is a pod of its own),
each call loads the class in its own process.
"""

import contextlib
import ctypes
import hashlib
import importlib
import json
import os
import re
import select
import shutil
import signal
import socket
import struct
import sys
import tempfile
import threading
import time
import traceback

from zenthros import errors
from zenthros.core.agent import AgentClient
from zenthros.core.checkpoint import forget_acked
from zenthros.core.env import JobEnv
from zenthros.core.storage import partial_path, store_for
from zenthros.remote import bundle, envs, payload, runner
from zenthros.remote.callformat import EXIT_ERROR

SOCKET = "s"
OUTPUT = "output"
# How often a runner copies what the process wrote.
FOLLOW_SECONDS = 0.1
# The agent's word for a machine that keeps none (executionreport.CodeClassNotKept).
NOT_KEPT = "CLASS_NOT_KEPT"
# How long the agent may take to start the process: more than its own bound.
START_TIMEOUT = 90
# How long a process waits for its first call, whose idle holds from then on.
FIRST_CALL_SECONDS = 60
# A process that goes before it takes the call is replaced. Calls to two
# versions of a class at once (this computer runs several jobs) replace each
# other's, and one may lose its turn many times; past this many, something
# ends each process.
TRIES = 100
# What the process starts with of its first call's environment: what a Python
# and what it is linked with read as they start, and where the machine keeps
# the runner's packages, by which it reads its first call. The rest, the job's
# secrets among it, comes with each call, and is never written to a disk or
# shown in a command.
START_ENV = re.compile(r"PATH|HOME|USER|SHELL|LANG|TZ|TMPDIR|XDG_CACHE_HOME|ZENTHROS_ENV_CACHE|"
                       r"(ZENTHROS_RUNNER_|LC_|LD_|PYTHON|MALLOC_|GLIBC_|CUDA_|NVIDIA_).*")
# Where a job sees a file secret at its usual place, and what says where the
# machine keeps those of a job that is in no container.
SECRETS_FOLDER, SECRETS_ENV = "/var/run/zenthros/secrets", "ZENTHROS_SECRETS_DIR"
_CHANGED = {
    "load": "its __init__, what that uses, or its arguments changed",
    "python": "its packages changed",
    "variables": "its variables or secrets changed",
    "place": "its image=, gpu=, cpu= or memory= changed",
    "sdk": "the SDK changed",
}


def _version(kept):
    """What a loaded class must share with a call to serve it, as this process
    is: by part, for the call to say which one changed."""
    # A secret's name is its variable's, or the path of its file.
    folder = os.environ.get(SECRETS_ENV, SECRETS_FOLDER)
    variables = json.dumps({name: _what(re.sub(f"^{SECRETS_FOLDER}(?=/)", lambda _: folder, name)) if name.startswith("/")
                            else os.environ.get(name) for name in kept["variables"]}, sort_keys=True)
    return {"load": kept["load"], "sdk": kept["sdk"], "place": kept["place"],
            "python": f"{sys.executable} {os.environ.get(envs.READY_ENV, '')} {envs.base_site()}",
            "variables": hashlib.sha256(variables.encode()).hexdigest()}


# --- the runner's side ------------------------------------------------------


def hand_over(envelope, request):
    """The call run by the process that keeps its class: the code its job ends
    with. None where this machine keeps none: the runner loads it itself."""
    if not JobEnv.current().endpoint:
        return None
    kept = envelope["class"]
    version = _version(kept)
    request = {**request, "envelope": envelope, "env": dict(os.environ), "version": version}
    message = payload.dump(request)
    gone = said = ""
    for _ in range(TRIES):
        path = _process(kept, version, gone)
        if path is None:
            return None
        with _connected(path) as conn:
            if conn is not None and _sent(conn, message):
                answers = conn.makefile("rb", buffering=0)
                taken = _line(answers)
                if taken:
                    said_so = json.loads(taken)
                    if "failed" in said_so:
                        raise errors.ReportError(NOT_KEPT, f"the process that keeps {kept['name']} could not take the call:\n"
                                                           f"{said_so['failed']}")
                    why = said_so["refused"]
                    if not why:
                        return _ended(_followed(conn, answers), kept["name"])
                    if why != said:
                        print(f"zenthros: {kept['name']} loads again: {why}", file=sys.stderr, flush=True)
                    said = why
        gone = path
    raise errors.ReportError(NOT_KEPT, f"the process that keeps {kept['name']} ended {TRIES} times before it took the call")


def _process(kept, version, gone):
    """The socket of the process that keeps the class, or None."""
    env = {name: value for name, value in os.environ.items() if START_ENV.fullmatch(name)}
    env["PYTHONPATH"] = _python_path(kept["sdk"])
    try:
        command = [sys.executable, "-m", "zenthros.remote", "keep", json.dumps(version)]
        return AgentClient().kept_class(JobEnv.current().job_id, gone, command, env, timeout=START_TIMEOUT)["socket"]
    except errors.ReportError as err:
        if err.code == NOT_KEPT:
            return None
        raise


def _python_path(sdk):
    """The job's PYTHONPATH with the SDK's core it shipped in a folder of this
    machine's cache instead of the job's own, which goes with the job."""
    own = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    path = [entry for entry in os.environ.get("PYTHONPATH", "").split(os.pathsep) if entry]
    if not sdk:  # the image's SDK, where it is
        return os.pathsep.join([own, *path])
    folder = os.path.join(envs.cache_root(), f"sdk-{sdk}")
    if not os.path.isdir(folder):
        partial = tempfile.mkdtemp(prefix=".sdk-", dir=envs.cache_root())
        shutil.copytree(os.path.join(own, "zenthros"), os.path.join(partial, "zenthros"),
                        ignore=shutil.ignore_patterns("__pycache__"))
        try:
            os.rename(partial, folder)
        except OSError:  # another job put it there meanwhile
            shutil.rmtree(partial, ignore_errors=True)
    return os.pathsep.join([folder, *(entry for entry in path if os.path.realpath(entry) != os.path.realpath(own))])


@contextlib.contextmanager
def _connected(path):
    """A connection to path, or None. By its folder's descriptor: a socket's
    path holds 107 bytes, and a state directory's may pass it."""
    with socket.socket(socket.AF_UNIX) as conn:
        try:
            folder = os.open(os.path.dirname(path), os.O_PATH | os.O_DIRECTORY)
        except OSError:
            yield None
            return
        try:
            conn.connect(f"/proc/self/fd/{folder}/{os.path.basename(path)}")
        except OSError:
            conn = None
        finally:
            os.close(folder)
        yield conn


def _sent(conn, message):
    try:
        conn.sendall(struct.pack("!Q", len(message)) + message)
    except OSError:
        return False
    return True


def _line(answers):
    """The process's next line, b"" when it ended first."""
    try:
        return answers.readline()
    except ConnectionResetError:
        return b""


def _followed(conn, answers):
    """The process's last line, once what it wrote until then is on this job's
    log."""
    output = socket.recv_fds(conn, 1, 1)[1]
    at, answer = 0, None
    while answer is None:
        if select.select([conn], [], [], FOLLOW_SECONDS)[0]:
            answer = _line(answers)
        while chunk := os.pread(output[0], 1 << 16, at):
            runner.on_its_log(chunk)
            at += len(chunk)
    return answer


def _ended(answer, name):
    if answer:
        return json.loads(answer)["code"]
    print(f"zenthros: the Python that keeps {name} ended in this call: the next one loads it again", file=sys.stderr, flush=True)
    # As the function's own Python would have ended the job: its agent says
    # whether the machine ran out of memory, and a retry runs it again.
    os.kill(os.getpid(), signal.SIGKILL)
    os._exit(128 + signal.SIGKILL)  # a container's first process is not killed by itself


# --- the process's side -----------------------------------------------------


def keep(version):
    """Serve the calls to one class, one at a time, until none comes for its
    idle. version: what this process was started as (_version). Never returns:
    it ends with all it started."""
    envs.use_base()
    home = os.getcwd()
    held, idle = Held(home, version), FIRST_CALL_SECONDS
    with open(OUTPUT, "ab+", buffering=0) as output, socket.socket(socket.AF_UNIX) as listener:
        for stream in (1, 2):
            os.dup2(output.fileno(), stream)
        # Named once it listens: the agent gives its path to a job then.
        listener.bind(SOCKET + ".next")
        listener.listen(64)
        os.rename(SOCKET + ".next", SOCKET)
        while True:
            listener.settimeout(idle)
            try:
                conn, _ = listener.accept()
            except TimeoutError:
                _end()
            with conn:
                conn.settimeout(None)
                try:
                    request = _received(conn)
                    # Its runner went while it waited its turn: nothing to end.
                    if request is None or select.select([conn], [], [], 0)[0]:
                        continue
                    idle = request["envelope"]["class"]["idle"]
                    output.truncate(0)
                    store, refused = _taken(request, held)
                except Exception:  # noqa: BLE001 - another process would end the same
                    _answer(conn, {"failed": traceback.format_exc()})
                    _end()
                _answer(conn, {"refused": refused})
                if refused:
                    _end()
                _serve(conn, request, store, held, output)
                os.chdir(home)


def _received(conn):
    """The request, or None when its runner went."""
    with conn.makefile("rb") as sent:
        size = sent.read(8)
        message = sent.read(struct.unpack("!Q", size)[0]) if len(size) == 8 else b""
    return payload.load(message) if message and len(message) == struct.unpack("!Q", size)[0] else None


def _wear(environment):
    """The job's environment in place of the last one's. Only what differs is
    set: another thread may be reading the rest."""
    # Whose process this is: its own, never the job's it serves.
    wanted = {**environment, envs.OWNER_ENV: os.environ.get(envs.OWNER_ENV, "")}
    for name in set(os.environ) - set(wanted):
        del os.environ[name]
    for name, value in wanted.items():
        if os.environ.get(name) != value:
            os.environ[name] = value


def _taken(request, held):
    """This process made the call's, but for running it: its store, and why
    the object cannot take it, "" when it can."""
    _wear(request["env"])
    # The checkpoints this process saved are other jobs'.
    forget_acked()
    os.chdir(request["folder"])
    store = store_for(request["base"])  # with no bucket, a folder of the job's own directory
    os.chdir(request["project"] or request["folder"])
    return store, held.refuses(request["envelope"], request["version"], request["project"], request["front"])


def _serve(conn, request, store, held, output):
    envelope = request["envelope"]
    with contextlib.suppress(OSError):  # its runner went: so does this process, next
        socket.send_fds(conn, [b"\0"], [output.fileno()])
    served = threading.Event()
    watch = threading.Thread(target=_end_with_its_runner, args=(conn, served), daemon=True)
    watch.start()
    try:
        code = runner._run(envelope, request["is_map"], request["index"], None, store, request["result_uri"],
                           request["producer"], request["machine"], sys.stderr, request["folder"], held)
        held.saw()
    except Exception:  # noqa: BLE001 - its store, say: the job ends as its runner's own Python would
        traceback.print_exc()
        code, held.object = EXIT_ERROR, None
    sys.stdout.flush()
    sys.stderr.flush()
    served.set()
    _answer(conn, {"code": code})
    watch.join()  # until its runner copied all this call wrote
    if held.object is None:
        # Its __init__ failed, say: what it took goes with this process.
        _end()


def _answer(conn, answer):
    with contextlib.suppress(OSError):  # its runner went: the next call is another's
        conn.sendall(json.dumps(answer).encode() + b"\n")


def _end_with_its_runner(conn, served):
    """The runner went midway (its job cancelled, out of time): so does the
    call, which nothing else can stop."""
    with contextlib.suppress(OSError):
        conn.recv(1)
    if not served.is_set():
        _end()


def _end():
    """Now, with what it started: a thread of the class's would hold a plain
    exit back for good."""
    # A container's first process is not killed by itself, nor is there one to
    # kill when it is alone: it leaves, and all of the container goes with it.
    with contextlib.suppress(ProcessLookupError):
        os.killpg(os.getpgrp(), signal.SIGKILL)
    os._exit(0)


class Held:
    """The class's object, and what a call must share with it. home: the
    folder of the process that holds it."""

    def __init__(self, home, version=None):
        self.object, self.inputs = None, runner.Inputs(home)
        self.version, self.code = version, ""
        # The project's code, in one folder for every call: a module goes on
        # reading what is beside it once the call that brought it ended.
        self.home, self.front = os.path.join(home, "project"), []
        # What its load read of it: files, and folders it listed, by what they
        # were; and every module of it that is loaded. Another version of one
        # is not what this process holds.
        self.project, self.read = "", {}
        self.modules = set()

    def refuses(self, envelope, version, project, front):
        """Why this object cannot take the call, "" when it can. A call whose
        class has new code but loads the same takes it here."""
        for part, why in _CHANGED.items():
            if version[part] != self.version[part]:
                return why
        code = envelope["code"]["sha256"] if project else ""
        if project and code != self.project:
            for name, was in self.read.items():
                if _what(os.path.join(project, name)) != was:
                    return f"{name or 'the folder of the project'} changed"
            _same_files(project, self.home)
            self.project = code
        self._look_in([self._ours(path, project) for path in front])
        kept = envelope["class"]
        if self.object is None:
            return ""
        if kept["code"] != self.code:
            try:
                self.object.__class__ = bundle.cloudpickle().loads(kept["cls"])
            except Exception as err:  # noqa: BLE001 - whatever it is, the load meets it again and says it
                return f"its new code does not fit the object loaded ({type(err).__name__}: {err})"
            self.code = kept["code"]
            print(f"zenthros: {kept['name']} was already loaded, and took its new code", file=sys.stderr, flush=True)
        else:
            print(f"zenthros: {kept['name']} was already loaded", file=sys.stderr, flush=True)
        return ""

    def _ours(self, path, project):
        """path, in the project's folder here when it is in the call's copy."""
        return self.home + path[len(project):] if project and (path + os.sep).startswith(project + os.sep) else path

    def _look_in(self, front):
        """sys.path with the call's folders first, in place of the last call's."""
        sys.path[:] = [*front, *(entry for entry in sys.path if entry not in self.front)]
        self.front = front
        importlib.invalidate_caches()

    def method(self, envelope, name):
        """The object's method, the class loaded first when it is not."""
        kept = envelope["class"]
        if self.object is None:
            self._load(kept)
        return getattr(self.object, name)

    def _load(self, kept):
        began = time.monotonic()
        loads = bundle.cloudpickle().loads
        cls = loads(kept["cls"])
        sys.modules["__main__"] = runner._caller_main(cls.__init__)
        init = runner.resolve(loads(kept["init"]), None, self.inputs.room)
        # Not what it wrote there itself.
        there = {name: _what(name) for name in ["", *runner._tree(".")]}
        opened = _Opened([".", self.home])
        made = cls(*init["args"], **init["kwargs"])
        self.read = {name: there[name] for name in opened.names(there) if name in there}
        self.object, self.code = made, kept["code"]
        print(f"zenthros: {kept['name']} loaded in {time.monotonic() - began:.1f} s", file=sys.stderr, flush=True)

    def saw(self):
        """Note the project's modules this call brought."""
        # Those before it are noted, and a library as torch has thousands.
        brought = [module for name, module in list(sys.modules.items()) if name not in self.modules]
        self.modules.update(sys.modules)
        root = os.path.realpath(self.home) + os.sep
        for module in brought:
            path = os.path.realpath(getattr(module, "__file__", None) or os.sep)
            if path.startswith(root):
                self.read[path[len(root):]] = _what(path)


def _same_files(source, target):
    """target's files made source's, each whole or not at all, but for the
    ones that are already."""
    wanted = runner._tree(source)
    for name in sorted(runner._tree(target) - wanted, reverse=True):
        path = os.path.join(target, name)
        with contextlib.suppress(OSError):  # a folder where something else was written
            os.rmdir(path) if os.path.isdir(path) else os.remove(path)
    os.makedirs(target, exist_ok=True)
    for name in sorted(wanted):
        ours, theirs = os.path.join(target, name), os.path.join(source, name)
        if os.path.isdir(theirs):
            os.makedirs(ours, exist_ok=True)
        elif _what(ours) != _what(theirs):
            partial = partial_path(ours)
            shutil.copy(theirs, partial)
            os.replace(partial, ours)


def _what(path):
    """What a file holds, or the names a folder does; "" for neither."""
    try:
        if os.path.isdir(path or "."):
            return sorted(os.listdir(path or "."))
        with open(path, "rb") as fh:
            return hashlib.sha256(fh.read()).hexdigest()
    except OSError:
        return ""


class _Opened:
    """What is opened from now on in the folders of the same project, whoever
    opens it: this Python, a library's own code, a server started here. The
    kernel says it (inotify)."""

    IN_OPEN, IN_ISDIR, IN_Q_OVERFLOW = 0x20, 0x40000000, 0x4000

    def __init__(self, roots):
        # Read before any is watched, and not again: names() reading a folder
        # would be one more opened, for ever.
        found = [(root, folder, any(name.endswith(".py") for name in [*folders, *files]))
                 for root in roots for folder, folders, files in os.walk(root)]
        libc = ctypes.CDLL(None)
        self.fd = libc.inotify_init1(os.O_NONBLOCK | os.O_CLOEXEC)
        self.folders = {libc.inotify_add_watch(self.fd, os.fsencode(folder), self.IN_OPEN):
                        (root, os.path.relpath(folder, root), of_code) for root, folder, of_code in found}

    def names(self, everything):
        """Their names in the project. everything: what to say when the kernel
        does not (it has no room for more watches, or for all it saw)."""
        found, told = set(), self.fd >= 0 and -1 not in self.folders
        while told:
            try:
                events = os.read(self.fd, 1 << 16)
            except BlockingIOError:
                break
            while events:
                watch, mask, _, size = struct.unpack_from("iIII", events)
                name, events = events[16:16 + size].rstrip(b"\0"), events[16 + size:]
                told = told and not mask & self.IN_Q_OVERFLOW
                if told and not (name and mask & self.IN_ISDIR):
                    root, folder, of_code = self.folders[watch]
                    # A folder of code: Python lists it to import from it.
                    if name or root == "." or not of_code:
                        found.add(os.path.normpath(os.path.join(folder, os.fsdecode(name))))
        if self.fd >= 0:
            os.close(self.fd)
        return {"" if name == "." else name for name in found} if told else everything
