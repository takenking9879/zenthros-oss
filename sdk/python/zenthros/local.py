# SPDX-License-Identifier: Apache-2.0

"""This computer as a backend of your Workspace, in a container.

    lb = zenthros.LocalBackend.create("zenthros-pipeline:local", cpus=2, memory="4g")
    lb.wait_ready()                    # registered, healthy, accepting work, Private to you
    zenthros.run(fn, on=lb)            # only jobs that name it reach it
    lb.remove()                        # retired at the API first, then the container goes

    lb = zenthros.LocalBackend.attach("a-container-already-running")

zenthros-api gives the join (POST /backends, which needs the role
zenthros:workspace-backend-owner): a one-use token, for a backend Private to
the Workspace and Named, so the Scheduler never sends it a job that did not
ask for it. The SDK runs the join's two steps in the container through
docker exec, each on standard input: the token is never an argument, so
it shows in no process list, no `docker inspect` and no error.

The container create() starts has nothing of the host: no privileges, no
capabilities, no mounts, no devices, the default network. Its limits are
hard: memory and memory-swap are the same, so a job that needs more dies in
the container and not the machine. Its jobs run as processes in the image,
as the image's user; the agent needs sh and python3, nothing else. For
zenthros.run the image also needs zenthros' own dependency (cloudpickle) and
boto3: the job reads its call from the Workspace's s3:// store.

The agent is not the container's first process (sleep is, under docker's
init): stopping the container ends its jobs as a lost machine, and the
Controller sends them elsewhere. remove() retires the backend first.

A container create() starts comes back when Docker does (--restart
unless-stopped), as a VM's agent comes back with its machine: its command
attaches the agent again as it was (zenthros-agent attach --resume), with
its files and environments. One stopped by hand stays stopped until
zenthros attach NAME starts it with the hub's agent (update()).
"""

import re
import subprocess
import sys
import time
from dataclasses import dataclass

from zenthros import errors
from zenthros.jobs import hubconn
from zenthros.remote.options import hub_client
from zenthros.view import Backend

_sleep = time.sleep

# Where install-container.sh puts the agent (pkg/zenadm/attach.go).
AGENT = "/tmp/zenthros/bin/zenthros-agent"

# The labels of a container create runs here: the backend it joined as, its
# Workspace and the name it was given. The SDK finds its containers by them.
BACKEND_LABEL = "zenthros.ai/backend"
WORKSPACE_LABEL = "zenthros.ai/workspace"
NAME_LABEL = "zenthros.ai/name"
# The hub it joined (its address, as the SDK reached it): only that hub's
# list says whether its machine is still there.
HUB_LABEL = "zenthros.ai/hub"
# The container's command. In one that never attached (its first start)
# the resume finds nothing to resume, and sleep runs.
COMMAND = f'"{AGENT}" attach --resume --wait 0 >/dev/null 2>&1; exec sleep infinity'
# How long revive() waits for the agent to say it is attached again.
REVIVE_WAIT = "120s"
# A container's agent after its installer ran again: stopped (a job gets
# its grace), then attached again by the zenadm the installer wrote, which
# checks the new agent against its release's pin (attach --resume, with
# the certificate it has).
RESTART_AGENT = f'"{AGENT}" attach --stop && zenadm join --resume --wait {REVIVE_WAIT}'
# ports= of create: published on this computer's loopback only, and the
# agent says that address (agent/endpoints.go reads the template), not the
# container's own, which this computer may not reach.
PORTS_LABEL = "zenthros.ai/ports"
ENDPOINT_TEMPLATE = "ZENTHROS_ENDPOINT_TEMPLATE={scheme}://127.0.0.1:{port};scope=Private"

_PATH_HINT = re.compile(r'run (export PATH="[^"]+:\$PATH") first')
_SECRET = re.compile(r"--(token|ts-authkey) '([^']+)'")


def hide_secrets(text, join_line):
    """text with the join line's secrets taken out: its token, and the
    tailnet key a join over the hub's tailnet carries. Both are single use,
    but good until the machine joins."""
    for flag, secret in _SECRET.findall(join_line):
        text = text.replace(secret, "<key>" if flag == "ts-authkey" else "<token>")
    return text


def _docker(docker, args, stdin=None, timeout=600):
    """Run docker with args, stdin on its standard input. Returns the exit
    code and what it printed, stdout and stderr together. One that is there
    and cannot run (Docker Desktop's link on WSL while it is stopped answers
    EIO) exits 126, as a shell says it, with the reason."""
    try:
        done = subprocess.run([docker, *args], input=stdin, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                              text=True, timeout=timeout, check=False)
    except FileNotFoundError:
        raise errors.ValidationError(f"no docker at {docker!r}: install Docker, or pass docker= the path") from None
    except subprocess.TimeoutExpired:
        return 124, f"docker {args[0]} did not finish in {timeout} s"
    except OSError as e:
        return 126, f"{docker} cannot run here: {e.strerror}"
    return done.returncode, done.stdout or ""


@dataclass
class Status:
    """What the API says of the backend, check by check. waiting_for names
    the first check that does not hold yet; empty when all do."""

    registered: bool = False
    healthy: bool = False
    open: bool = False
    accepting: bool = False
    private: bool = False
    waiting_for: str = "registered"
    backend: Backend = None

    @property
    def ready(self):
        return not self.waiting_for


class LocalBackend:
    """A container joined to the Workspace as a backend."""

    def __init__(self, client, backend_id, container, created, docker="docker"):
        self._client = client
        self.id = backend_id
        self.workspace = client.workspace
        self.container = container
        self.created = created
        self.docker = docker

    @classmethod
    def create(cls, image, *, cpus=2, memory="4g", name="", docker="docker", backend_name="", ports=()):
        """Start a container of image with cpus and memory as hard limits,
        and join it. name (the container's) defaults to zenthros-<backend
        id>; backend_name is what the Workspace calls the backend. ports:
        what a Service of it listens on, published on 127.0.0.1 only."""
        client = hub_client()
        join = client.join_backend(backend_name)
        backend_id = str(join.get("backendId") or "")
        container = name or f"zenthros-{backend_id}"
        lb = cls(client, backend_id, container, created=True, docker=docker)
        run = ["run", "-d", "--init", "--name", container, "--restart", "unless-stopped",
               "--cpus", str(cpus), "--memory", str(memory), "--memory-swap", str(memory),
               "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
               "--label", f"{BACKEND_LABEL}={backend_id}", "--label", f"{WORKSPACE_LABEL}={lb.workspace}",
               "--label", f"{HUB_LABEL}={client.server}",
               *(["--label", f"{NAME_LABEL}={backend_name}"] if backend_name else []),
               *_published(ports),
               image, "sh", "-c", COMMAND]
        code, out = _docker(docker, run)
        if code != 0:
            lb._undo(remove_container=False)
            raise errors.BackendJoinError(f"docker run {image}: {out.strip()}")
        lb._join(join)
        return lb

    @classmethod
    def attach(cls, container, *, docker="docker"):
        """Join a container that is already running. It stays yours:
        remove() retires the backend and stops the agent, not the container."""
        code, out = _docker(docker, ["inspect", "--format", "{{.State.Running}}", container])
        if code != 0 or out.strip() != "true":
            raise errors.ValidationError(f"container {container!r} is not running: {out.strip()}")
        client = hub_client()
        join = client.join_backend()
        lb = cls(client, str(join.get("backendId") or ""), container, created=False, docker=docker)
        lb._join(join)
        return lb

    def _join(self, join):
        """The join's two steps, each on the container's standard input. A
        failure revokes the token and removes a container this made."""
        def scrub(text):
            return hide_secrets(text, join.get("joinScript") or "")
        try:
            code, out = _docker(self.docker, ["exec", "-i", self.container, "sh"], stdin="exec 2>&1\n" + join["installScript"])
            if code != 0:
                raise errors.BackendJoinError(f"installing the agent in {self.container}: {scrub(out.strip())}")
            hint = _PATH_HINT.search(out)
            script = (hint.group(1) + "\n" if hint else "") + join["joinScript"]
            code, out = _docker(self.docker, ["exec", "-i", self.container, "sh"], stdin=script)
            if code != 0 or f"attached as backend {self.id}" not in out:
                raise errors.BackendJoinError(f"joining {self.container} as {self.id}: {scrub(out.strip())}")
        except BaseException:
            self._undo(remove_container=self.created)
            raise

    def _undo(self, remove_container):
        try:
            self._client.retire_backend(self.id)
        except errors.ZenthrosError as err:  # the error being undone is raised
            print(f"zenthros: could not retire {self.id}: {err}", file=sys.stderr)
        if remove_container:
            _docker(self.docker, ["rm", "-f", self.container])

    def status(self):
        """Each check from the API's list of the Workspace's backends."""
        found = [b for b in (Backend.from_api(info) for info in self._client.backends()) if b.id == self.id]
        if not found:
            return Status()
        b = found[0]
        checks = {
            "healthy": b.healthy,
            "open": not b.drained,
            # -1 while the agent installs its runtime: it runs nothing yet.
            "accepting": b.max_jobs >= 0,
            "private": b.access_mode == "Private" and b.workspaces == [self.workspace],
        }
        waiting = next((name for name, held in checks.items() if not held), "")
        return Status(registered=True, waiting_for=waiting, backend=b, **checks)

    def wait_ready(self, timeout=300, interval=2):
        """Wait until every check holds; returns the backend as the API
        last described it."""
        waited = 0
        with hubconn.waiting_until(time.monotonic() + timeout):
            while True:
                # The API away for a moment is "not ready yet": the callers
                # wait inside an undo, and a raise retired the backend.
                try:
                    current = self.status()
                except errors.TransientError:
                    current = Status(waiting_for="the API")
                if current.ready:
                    return current.backend
                if waited >= timeout:
                    raise errors.WaitTimeout(f"{self.id} not ready after {timeout} s (waiting for {current.waiting_for}): "
                                             f"see zenthros.targets()")
                _sleep(interval)
                waited += interval

    def resize(self, cpus=None, memory=None):
        """The container's limits, changed in place (docker update): its
        files and environments stay. memory as docker reads it ("6g"); swap
        stays equal to it, so the limit is still hard. The agent declares the
        new size on its next heartbeat."""
        args = ["update"]
        if cpus is not None:
            args += ["--cpus", f"{float(cpus):g}"]
        if memory is not None:
            args += ["--memory", memory, "--memory-swap", memory]
        code, out = _docker(self.docker, [*args, self.container])
        if code != 0:
            raise errors.ValidationError(f"docker update {self.container}: {out.strip()}")

    def revive(self):
        """The agent of a container create() made, attached again as it was:
        the container started if it was stopped, then attach --resume, which
        says "already attached" when it is. Raises with what the agent said
        when it does not come back."""
        code, out = _docker(self.docker, ["start", self.container], timeout=120)
        if code == 0:
            code, out = _docker(self.docker, ["exec", self.container, AGENT, "attach", "--resume", "--wait", REVIVE_WAIT],
                                timeout=180)
        if code != 0:
            raise errors.BackendJoinError(f"{self.container}: its agent did not come back: {out.strip()[-600:]}")

    def update(self, install, packages=()):
        """The agent of a container create() made, updated in place: the
        container started (a stopped one; a running one stays as it is), then
        packages (what its runner needs) installed as root, as its image did,
        install (a join's installScript, no secret in it) run again in it, and
        the agent restarted (RESTART_AGENT), the installed one. Its files and
        environments stay."""
        code, out = _docker(self.docker, ["start", self.container], timeout=120)
        if code == 0 and packages:
            code, out = _docker(self.docker, ["exec", "-u", "0", self.container, "python3", "-m", "pip", "install",
                                              "--no-cache-dir", "--quiet", "--disable-pip-version-check", *packages],
                                timeout=300)
        if code == 0:
            code, out = _docker(self.docker, ["exec", "-i", self.container, "sh"], stdin="exec 2>&1\n" + install)
        if code == 0:
            hint = _PATH_HINT.search(out)
            code, out = _docker(self.docker, ["exec", "-i", self.container, "sh"],
                                stdin=(hint.group(1) + "\n" if hint else "") + "exec 2>&1\n" + RESTART_AGENT + "\n",
                                timeout=300)
        if code != 0:
            raise errors.BackendJoinError(f"updating the agent in {self.container}: {out.strip()[-600:]}")

    def remove(self):
        """Retire the backend at the API (revoked, its access gone), then
        remove the container this made, or stop the agent in one it did not.
        A retire the API refuses leaves everything as it was."""
        self._client.retire_backend(self.id)
        if self.created:
            _docker(self.docker, ["rm", "-f", self.container])
        else:
            _docker(self.docker, ["exec", self.container, AGENT, "attach", "--stop"])

    def __repr__(self):
        return f"LocalBackend({self.id!r}, container={self.container!r}, workspace={self.workspace!r})"


def _published(ports):
    """docker run's flags for ports: each on this computer's loopback, the
    URL the agent says for them, and a label that names them."""
    if not ports:
        return []
    flags = [arg for port in ports for arg in ("-p", f"127.0.0.1:{port}:{port}")]
    return [*flags, "-e", ENDPOINT_TEMPLATE, "--label", f"{PORTS_LABEL}={','.join(str(p) for p in ports)}"]


