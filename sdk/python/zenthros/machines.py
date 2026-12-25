# SPDX-License-Identifier: Apache-2.0

"""The Workspace's machines: zenthros.create, zenthros.delete, and where
f.remote(on=...) runs.

    mi_pc = zenthros.create("local", name="mi-pc", cpus=4, memory="8Gi")
    entrenar.remote(on=mi_pc, params={"ruta": datos})
    entrenar.remote(on="local", params={...})     # a container for this call only
    zenthros.delete(mi_pc)

create("local") starts a container on this computer (zenthros.local) with
the cpus and memory as hard limits and joins it, Private to the Workspace,
by name; it returns only once the machine is ready, and undoes one that
never gets there. A name the Workspace already has is that machine. The
container's image is Python of this process's minor version, with what the
runner needs (cloudpickle, boto3, procps), built here once; a function's
own packages are installed where it runs (requirements=, packages=).

create("k8s:<cluster>") is the same container as a pod of a Kubernetes
backend of the Workspace (by its name or id): a Job there, with cpus and
memory as its requests and limits, that installs the agent and joins with
a token zenthros-api sealed to the cluster's agent, never in the job.

delete retires the machine at the API first (no job reaches it, its tokens
end), then removes its container when it is on this computer, or its pod's
job on its cluster.

attach("my-vm") connects a machine the user already has (zenthros.attaching):
the two lines to paste on it, or with host="ubuntu@address" over ssh, as
root. It joins Private to the Workspace and External: Zenthros never stops
it, and delete only retires it.
"""

import datetime
import hashlib
import math
import os
import random
import re
import secrets
import subprocess
import sys
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field

from zenthros import errors
from zenthros.core.storage import AT_ONCE
from zenthros.jobs import hubconn
from zenthros.jobs.handle import TERMINAL_PHASES
from zenthros.local import (
    BACKEND_LABEL,
    HUB_LABEL,
    PORTS_LABEL,
    RESTART_AGENT,
    WORKSPACE_LABEL,
    LocalBackend,
    _docker,
)
from zenthros.remote.options import hub_client
from zenthros.view import Backend, Pool

LOCAL = "local"
# create("k8s:<cluster>"): a pod of that Kubernetes backend.
POD = "k8s:"
# The label of a pod machine's job: the backend its pod joined as.
POD_LABEL = "zenthros.ai/machine-backend"
# How long create waits for a machine to be ready before it undoes it: a
# container here, a VM from a template.
READY_TIMEOUT = 600
VM_READY_TIMEOUT = 1200
# How long delete(wait=True) waits for a template's machine to go.
DELETE_TIMEOUT = 300
# PLACED_IDLE is the idle of a machine place() makes for one call: it ends
# that long after its last job, should its caller be gone before it deletes it.
PLACED_IDLE = "30m"
# The name the hub gives a machine a template's pool made for the
# Workspace's jobs (lifecycle.AutoMachineName).
AUTO_NAME = re.compile(r"(.+)-auto-[0-9a-f]{4}")
# How long a machine kept up lives unless create(max_lifetime=) says otherwise:
# one nobody remembers bills until then, not for ever.
KEPT_LIFETIME = "24h"
# How long sealing the store's credentials to a machine waits out an API
# that is away (a rollout of zenthros-api takes 2–3 min): the machine was
# made for the call, and a raise deletes it.
SEAL_TIMEOUT = 300
_sleep = time.sleep
# create("local")'s size when none is given; the environment may change it.
LOCAL_CPUS_ENV, LOCAL_MEMORY_ENV = "ZENTHROS_LOCAL_CPUS", "ZENTHROS_LOCAL_MEMORY"
DEFAULT_LOCAL_CPUS, DEFAULT_LOCAL_MEMORY = 2, "4Gi"

# The repository of local_image's tags.
LOCAL_IMAGE_REPO = "zenthros-python"

_LOCAL_DOCKERFILE = """\
# zenthros-python: what a function needs to run in a container of this
# computer. Python {minor} because cloudpickle needs the caller's minor;
# procps because Spark's scripts call ps.
FROM python:{minor}-slim-bookworm
RUN apt-get update \\
    && apt-get install -y --no-install-recommends procps curl ca-certificates \\
    && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir {packages}
RUN useradd --create-home --uid 1000 zenthros
USER zenthros
WORKDIR /home/zenthros
"""


@dataclass
class Machine:
    """One machine of the Workspace, as create() returns it."""

    name: str
    id: str = ""
    target: str = ""
    container: str = ""
    # A machine from a template is a pool of one: jobs reach it by its pool.
    pool: str = ""
    labels: dict = field(default_factory=dict)
    # A pod machine's job on its cluster.
    job: str = ""
    # A machine from a template made with idle: how long it stays up with no
    # job; the next call starts it again.
    idle: str = ""
    # A machine from a template: whose account it is made in and billed to.
    billed_to: str = ""
    # A container here: the ports it publishes to this computer, for serve.
    ports: tuple = ()
    # Made running its own image, which what it asked for completes.
    completes_image: bool = False
    # attach found its agent older than the hub's, on a machine of its own
    # (a VM, a provider's container): the lines that update it, to run there.
    update: tuple = ()

    def to_dict(self):
        """This machine as an agent or a script reads it."""
        return {"name": self.name, "id": self.id, "target": self.target, "pool": self.pool, "idle": self.idle,
                "billed_to": self.billed_to, "ports": list(self.ports)}

    def __str__(self):
        return self.name


@dataclass
class Placement:
    """Where a call goes: run() options, the machine made for it, and the
    name it goes to (what a call's receipt says)."""

    options: dict
    made: Machine = None
    name: str = ""
    # Its machine runs one job at a time (a VM's agent, a machine made from a
    # template): a map's tasks there run one after another.
    one_at_a_time: bool = False
    # An attached machine: its jobs have no price to ask for.
    attached: bool = False
    # The call as sent to a machine made of a template (_take), or None.
    sent: "Sent" = None

    @property
    def machine(self):
        """The one machine it goes to, "" for a template or a pool of several."""
        return self.name if "backend" in self.options or self.one_at_a_time else ""


def python_minor():
    return f"{sys.version_info.major}.{sys.version_info.minor}"


def local_defaults():
    """create("local")'s cpus and memory when none are given."""
    cpus = os.environ.get(LOCAL_CPUS_ENV) or DEFAULT_LOCAL_CPUS
    return float(cpus) if "." in str(cpus) else int(cpus), os.environ.get(LOCAL_MEMORY_ENV) or DEFAULT_LOCAL_MEMORY


_SIZE = re.compile(r"^\s*(\d+(?:\.\d+)?)\s*(Ti|T|t|Gi|G|g|Mi|M|m)?\s*$")


def docker_memory(value):
    """"8Gi", "512Mi", "4g" or a number of GiB, as docker --memory reads it."""
    match = _SIZE.match(str(value))
    if not match:
        raise errors.ValidationError(f"memory={value!r}: a size such as '8Gi' or '512Mi'")
    number, unit = float(match.group(1)), match.group(2) or "Gi"
    if unit in ("Mi", "M", "m"):
        return f"{int(number)}m"
    if unit in ("Ti", "T", "t"):
        number *= 1024
    return f"{int(number)}g" if number.is_integer() else f"{int(number * 1024)}m"


def bytes_of(value):
    """A size create() takes, in bytes."""
    text = docker_memory(value)
    return int(text[:-1]) << (30 if text.endswith("g") else 20)


def docker_capacity(docker="docker", info_format="{{.NCPU}} {{.MemTotal}}"):
    """(CPUs, memory bytes) the engine has here (info_format asks it, in its
    own words). Raises ValidationError when there is no engine to ask."""
    try:
        code, out = _docker(docker, ["info", "--format", info_format], timeout=30)
    except errors.ValidationError:
        code, out = 127, f"{os.path.basename(docker)} is not installed"
    # Warnings may come before the numbers.
    parts = out.split()[-2:]
    if code != 0 or len(parts) != 2 or not all(p.isdigit() for p in parts):
        name = "Docker" if os.path.basename(docker) == "docker" else os.path.basename(docker)
        raise errors.ValidationError(f"{name} is not running here ({out.strip() or 'its info failed'}): start it, "
                                     "or run on a machine of the Workspace (zenthros.targets())")
    return int(parts[0]), int(parts[1])


def fits_docker(cpus, memory, docker="docker"):
    """Refuses a size this computer's Docker cannot give: its agent declares
    at most what Docker has, so the machine would never say that size."""
    ncpu, total = docker_capacity(docker)
    if cpus is not None and float(cpus) > ncpu:
        raise errors.ValidationError(f"Docker here has {ncpu} CPUs: {cpus} is more than it can give")
    if memory is not None and bytes_of(memory) > total:
        raise errors.ValidationError(f"Docker here has {total / (1 << 30):.1f} GiB: {memory} is more than it can give "
                                     "(Docker Desktop gives more in Settings, Resources)")


def local_image(docker="docker"):
    """The default image of create("local"), built here once per Python
    minor and runner packages."""
    dockerfile = _LOCAL_DOCKERFILE.format(minor=python_minor(), packages=" ".join(_runner_packages()))
    tag = f"{LOCAL_IMAGE_REPO}:{python_minor()}-{hashlib.sha256(dockerfile.encode()).hexdigest()[:12]}"
    code, _ = _docker(docker, ["image", "inspect", tag], timeout=60)
    if code != 0:
        print(f"zenthros: building {tag}, once (Python {python_minor()} and the runner's packages)", file=sys.stderr)
        code, out = _docker(docker, ["build", "-t", tag, "-"], stdin=dockerfile, timeout=1800)
        if code != 0:
            tail = "\n".join(out.strip().splitlines()[-15:])
            raise errors.BackendJoinError(f"docker build {tag}:\n{tail}")
        _drop_replaced_local_images(docker, tag)
    return tag


def _drop_replaced_local_images(docker, tag):
    """The images of this minor that tag replaced (other runner packages, an
    SDK before this one): each stayed, 260 MB. One a container uses stays."""
    code, out = _docker(docker, ["image", "ls", "--format", "{{.Repository}}:{{.Tag}}", LOCAL_IMAGE_REPO], timeout=60)
    minor = tag.rpartition("-")[0] + "-"
    for old in out.split() if code == 0 else ():
        if old.startswith(minor) and old != tag:
            _docker(docker, ["image", "rm", old], timeout=60)


def _backends(client):
    return [Backend.from_api(info) for info in client.backends()]


def _find(client, key, offline=False):
    """The Workspace's machine named or numbered key; offline=True finds one
    whose agent is not connected now too (a This computer stopped)."""
    listed = _backends(client) if not offline else [Backend.from_api(b) for b in client.backends_with_offline()[0]]
    for backend in listed:
        if key in (backend.name, backend.id):
            return backend
    return None


def machine_named(client, name):
    """The Workspace's machine that goes by name, as targets() lists it: one
    by its own name or ID, or a template's by the name it was made with
    (create(name=)), whose backend goes by a name of its own: the one up in
    its pool now. None for no machine by that name; a template's with
    none up is said."""
    found = _find(client, name)
    if found is not None:
        return found
    made = _made(client)[1].get(name)
    if made is None:
        return None
    rows = (_answered(client.targets) or {}).get("targets") or []
    up = next((r["id"] for r in rows if r.get("pool") == made.get("pool") and r.get("id")), "")
    found = next((b for b in _backends(client) if b.id == up), None)
    if found is None:
        asleep = made.get("idle") and not (made.get("ready") or made.get("allocated") or made.get("provisioning"))
        state = (f"asleep: a call there starts it, such as zenthros.run('true', on={name!r})" if asleep
                 else "still starting: again once zenthros.targets() shows it Ready")
        raise errors.ValidationError(f"{name} has no machine up now ({state})")
    return found


def machine_names(client):
    """The names the Workspace's machines go by (machine_named's)."""
    return sorted({b.name or b.id for b in _backends(client)} | set(_made(client)[1]))


def _machine(backend, target=""):
    return Machine(name=backend.name or backend.id, id=backend.id, target=target)


def _python_fits(name, template, python):
    from zenthros.targetlist import python_problem

    problem = python_problem(name, (template or {}).get("python"), python)
    if problem:
        raise errors.ValidationError(problem)


def _needs_sealed_store(client, name, template, python, options):
    """Whether a call there must bring the store's credentials: a function
    call (read from an S3 store) on a template whose machines have no cloud
    identity to read it with (Vast.ai, RunPod), from a caller that brings
    none. On a host a third party runs, only when the caller accepts that
    its owner can read them, as any secret sent there."""
    if python is None or not template or template.get("cloudIdentity") is not False:
        return False
    from zenthros.core.storage import GCS_KEY_ENV, is_bucket
    from zenthros.remote.options import settings, store_of

    if not is_bucket(store_of(settings(), client)):
        return False
    if set((options or {}).get("secrets") or {}) & {"AWS_ACCESS_KEY_ID", GCS_KEY_ENV}:
        return False
    if template.get("untrustedHost") and not settings().untrusted_host_secrets:
        raise errors.ValidationError(
            f"{name}'s machines are hosts a third party runs (Vast.ai), whose owner can read a job's secrets, and a "
            f"function call there needs the store's credentials (for this Workspace's calls only, while the job runs). "
            f"zenthros.configure(untrusted_host_secrets=True) sends them; or run a command there "
            f"(zenthros.run('python train.py', on=...)), which needs none")
    return True


def _sealed_store(client, name, pool, options):
    """options with the store's credentials for the machine of pool, added
    to the caller's secrets= and env=. The hub's are named (zenthros-store):
    the controller seals them to whichever machine the job goes to, and
    renews them while it runs, so no machine is needed first. Your own
    bucket's are minted here and sealed to the machine up now, which the hub
    never sees."""
    from zenthros.remote.options import Secret, seconds, settings

    current = settings()
    carried = dict(options.get("secrets") or {})
    if not current.store:
        env, sources = _answered(lambda: client.store_access(pool))
        if not sources:
            raise errors.ValidationError(
                f"the hub gives no credentials of the store for {name}'s machines (it has no role to mint them "
                f"from): bring them (secrets={{'AWS_ACCESS_KEY_ID': ..., 'AWS_SECRET_ACCESS_KEY': ...}}), or run a "
                f"command there")
        for source in sources:
            carried[source.materialization.env_name] = Secret(source.type)
        return {"secrets": carried, "env": {**env, **(options.get("env") or {})}}
    rows = (_answered(client.targets) or {}).get("targets") or []
    machine = next((r.get("id") for r in rows if r.get("pool") == pool), "")
    if not machine:
        raise errors.ValidationError(
            f"{name} has no machine up to seal the store's credentials to (asleep, or still starting): a command "
            f"there starts it, zenthros.run('true', on={name!r}); call again once zenthros.targets() shows it Ready")
    from zenthros import userstore

    timeout = seconds(options.get("timeout"))
    env, sources = _answered(lambda: userstore.machine_access(current.store, machine, current.workspace, no_role=True,
                                                              timeout=timeout))
    for source in sources:
        carried[source.materialization.env_name] = Secret("encrypted-payload", payload=source.encrypted_payload)
    return {"secrets": carried, "env": {**env, **(options.get("env") or {})}}


def _sealed_here():
    """Whether the store's credentials are sealed here, to a machine up now
    (your own bucket), not named for the controller to seal (the hub's)."""
    from zenthros.remote.options import settings

    return bool(settings().store)


def _answered(call, timeout=SEAL_TIMEOUT):
    """call's answer, asked again while the API is away, up to timeout:
    then the outage is raised, and nothing goes without its credentials."""
    waited = 0
    with hubconn.waiting_until(time.monotonic() + timeout):
        while True:
            try:
                return call()
            except errors.TransientError:
                if waited >= timeout:
                    raise
                _sleep(5)
                waited += 5


def _template_fits(client, name, template, python, ports, image=""):
    """A call there, before a machine is made. A job in its own image runs
    that image's Python, which the runner completes: the template's says
    nothing about it."""
    if not image:
        _python_fits(name, template, python)
    _ports_open(name, template, ports)


def _ports_open(name, template, ports):
    """A service's ports on a template's machine: only those its pool
    exposes (exposedPorts) reach it, so any other is refused here, before a
    machine is made, rather than by the controller after."""
    if not ports:
        return
    exposed = sorted((template or {}).get("ports") or [])
    missing = sorted(set(ports) - set(exposed))
    if not missing:
        return
    where = f"publishes {exposed}" if exposed else "publishes no port"
    there = f"serve on {exposed} there, or " if exposed else ""
    raise errors.ValidationError(
        f"{name} {where}, so a service on {missing} would not be reached: {there}serve on a container here: "
        f"create('local', ports={sorted(ports)})")


def _made(client):
    """(templates, machines) of the Workspace, by name; empty where the API
    has none to give (404: an installation without templates). An outage is
    raised: read as "none", a call on a machine without a cloud identity
    went without its store's credentials."""
    try:
        listed = client.machines()
    except errors.NotFound:
        return {}, {}
    return ({t["name"]: t for t in listed.get("templates") or []},
            {m["name"]: m for m in listed.get("machines") or []})


# How long the names of the templates and their machines are taken as read, to
# tell an attached machine's name from theirs: a call there asks the hub where
# the machine is, and not for them each time.
NAMES_KEPT = 60.0


def _made_lately(client):
    """_made, as read at most NAMES_KEPT seconds ago."""
    at, made = getattr(client, "_made_lately", (None, None))
    if at is None or time.monotonic() - at > NAMES_KEPT:
        made = _made(client)
        client._made_lately = time.monotonic(), made
    return made


def _from_template(view):
    from zenthros.targetlist import billed_to

    return Machine(name=view["name"], target=view.get("template", ""), pool=view.get("pool", ""),
                   idle=view.get("idle", ""), billed_to=billed_to(view))


def _idle(idle):
    """idle as the API reads it: "30m", or a number of seconds."""
    if idle is None or idle == "":
        return ""
    if isinstance(idle, (int, float)) and not isinstance(idle, bool):
        return f"{int(idle)}s"
    return str(idle)


def _max_lifetime(value):
    """max_lifetime as the API reads it: "24h", "2d" or seconds; None is no limit."""
    from zenthros.remote.options import seconds

    return "" if value is None else f"{int(seconds(value, 'max_lifetime'))}s"


def _create_from_template(client, template, name, idle="", boot=False, max_lifetime=None, asks=None, **image):
    name = name or f"{template}-{secrets.token_hex(2)}"
    view = client.create_machine(template, name, idle, boot=boot, max_lifetime=_max_lifetime(max_lifetime), **(asks or {}), **image)
    made = _from_template(view)
    made.completes_image = bool(image)
    if idle and not boot:
        # Asleep until its first call: nothing to wait for.
        return made
    waited = 0
    with errors.undone_on_failure((f"delete {made.name}", lambda: client.delete_machine(made.name))), \
            hubconn.waiting_until(time.monotonic() + VM_READY_TIMEOUT):
        while True:
            # The API away for a moment (a rollout) is "not up yet": the
            # boot is waited for until its timeout, never undone for it.
            try:
                current = _made(client)[1].get(made.name) or {}
            except errors.TransientError:
                current = {}
            if int(current.get("ready") or 0) + int(current.get("allocated") or 0) >= 1:
                return made
            if current.get("runtimeFailure"):
                raise errors.ValidationError(f"{template}'s machine cannot prepare what it was asked: {current['runtimeFailure']}")
            if current.get("held"):
                # A cap of the administrator: it comes up only once the cap
                # lets it, so nothing is kept waiting to spend later.
                raise errors.Refused(f"{template}'s machine {made.name} is held back: {current['held']}. Nothing was "
                                     "made; zenthros.spend() shows each cap and what it leaves: end a machine "
                                     "(zenthros.delete) or ask your administrator to raise the cap")
            if waited >= VM_READY_TIMEOUT:
                raise errors.WaitTimeout(f"machine {name} from {template} not up after {VM_READY_TIMEOUT} s")
            _sleep(2)
            waited += 2


def _cluster(client, target):
    """The Kubernetes backend create("k8s:<cluster>") names, by name or id."""
    key = target[len(POD):]
    clusters = [b for b in _backends(client) if b.type == "k8s"]
    for cluster in clusters:
        if key and key in (cluster.name, cluster.id):
            return cluster
    raise errors.ValidationError(f"create({target!r}): Workspace {client.workspace} has no Kubernetes cluster {key!r}; "
                                 f"it has {sorted(c.name or c.id for c in clusters)}")


def k8s_memory(value):
    """A size create() takes, as Kubernetes reads it."""
    size = bytes_of(value)
    return f"{size >> 30}Gi" if size % (1 << 30) == 0 else f"{size >> 20}Mi"


def _runner_packages():
    """What a function's runner needs on the Python of a machine made here
    (a This computer's image): runner_packages', at this
    process's versions, and boto3 for any S3 store. One it lacks starts
    every call twice (runner.ensure_runner)."""
    from zenthros.remote.call import runner_packages

    return ["boto3", *runner_packages("")]


def pod_script(install):
    """The pod's one process: the agent (install, no secret), the join from
    the sealed ZENTHROS_JOIN, then sleep, which does not keep the token. The
    join names this Python (_create_pod): the agent installs the runner's
    packages with uv before it takes a job. The agent is not the pod's first
    process: the pod going ends its jobs as a lost machine.

    The pod is a job of the cluster's agent, which gives it its own
    ZENTHROS_* (its report endpoint and token, its job's ID): the machine's
    agent is its join's, so the join sees none of them. Read as its own,
    the endpoint sent its jobs' reports to the cluster's agent, which
    refused their tokens."""
    return "\n".join([
        "set -eu",
        install.rstrip("\n"),
        'export PATH="/usr/local/bin:${PATH}"',
        'join="$ZENTHROS_JOIN"',
        "for name in $(env | sed -n 's/^\\(ZENTHROS_[A-Za-z0-9_]*\\)=.*/\\1/p'); do unset \"$name\"; done",
        'printf \'%s\\n\' "$join" | sh',
        "unset join",
        "exec sleep infinity",
    ]) + "\n"


def _pod_job(client, cluster, join, sealed, cpus, memory, image, gpu):
    from zenthros.jobs import spec as S
    from zenthros.jobs.http import _sealed_source
    from zenthros.remote.call import _compute

    backend_id = str(join.get("backendId") or "")
    return S.Job(
        name=f"machine-{backend_id}",
        labels={POD_LABEL: backend_id},
        spec=S.Spec(
            workspace=client.workspace,
            target=S.Target(backends=[cluster.id]),
            compute=_compute(cpus, memory, gpu, "", None),
            workload=S.Workload(kind="Job", template=S.Template(
                command=["sh", "-c", pod_script(join["installScript"])],
                image=image or f"python:{python_minor()}-slim-bookworm",
                secret_sources=[_sealed_source(ref) for ref in sealed],
                # A spent token is not tried again.
                restart_policy=S.RestartPolicy(backoff_limit=0),
            )),
        ),
    )


def _create_pod(client, target, name, cpus, memory, image, gpu):
    """A pod of the cluster, joined as a Private machine of the Workspace;
    returned once ready. One that never gets there is retired, then its
    job goes."""
    cluster = _cluster(client, target)
    default_cpus, default_memory = local_defaults()
    cpus = cpus if cpus is not None else default_cpus
    memory = memory if memory is not None else default_memory
    # This Python: the pod's agent completes the image's to it, with what
    # the runner needs, before it is ready.
    join = client.join_backend(name or "", python=python_minor())
    backend_id = str(join.get("backendId") or "")
    job = ""
    # Retired first, then the pod: never a machine nobody holds.
    with errors.undone_on_failure((f"retire {backend_id}", lambda: client.retire_backend(backend_id)),
                                  ("delete its pod", lambda: job and client.delete(job))):
        sealed = client.seal(cluster.id, {"ZENTHROS_JOIN": join["joinScript"]})
        made = _pod_job(client, cluster, join, sealed, cpus, memory, image, gpu)
        client.submit(made)
        job = made.name
        LocalBackend(client, backend_id, "", created=False).wait_ready(timeout=READY_TIMEOUT, interval=5)
    return Machine(name=name or backend_id, id=backend_id, target=target, job=job)


def create(target=LOCAL, *, name=None, cpus=None, memory=None, image=None, docker="docker", dry_run=False, idle=None,
           ports=None, max_lifetime=KEPT_LIFETIME, gpu=None, max_usd_h=None, download_gb=None, upload_gb=None):
    """A machine of the Workspace, ready for jobs. target "local" starts a
    container here; the name of a machine the Workspace has returns it.
    idle="30m" (a template's machine only): after that long with no job the
    machine is deleted, with its disk (never stopped and kept), and the next
    call makes a new one from the template; create returns at once and the
    first call makes the first one. dry_run=True makes nothing: it returns what
    would be made or used (zenthros.targetlist.Plan), its size and price,
    and what is missing. ports=[8000] ("local" only): what a Service on it
    listens on, published to this computer (http://127.0.0.1:8000) and no
    further; a template's machines publish what its pool exposes.
    max_lifetime="24h" (a template's machine only, and its default without
    idle=): it ends that long after it was made, job or no job, with
    MACHINE_LIFETIME for a job on it; max_lifetime=None keeps it until delete.
    On a template's machine, cpus=, memory= and gpu="RTX 5090" are the least it
    has: the cheapest of the template's types with all of it; its first type
    when all are left out. A pod has the GPUs gpu= asks, as a function's: a
    number of them, or a model. max_usd_h=0.80 is the most it costs an hour, never
    over the template's own. For a template that rents from a market
    (Vast.ai), download_gb= and upload_gb= are what it will move: the host
    whose whole session costs least is rented, not the cheapest hour."""
    idle = _idle(idle)
    _max_lifetime(max_lifetime)
    if max_lifetime not in (None, KEPT_LIFETIME) and (target == LOCAL or target.startswith(POD)):
        raise errors.ValidationError(f"create({target!r}, max_lifetime=): max_lifetime is for a machine from a template, "
                                     "which zenthros.targets() lists; a container or pod here ends with delete")
    ports = _ports(ports)
    if ports and target != LOCAL:
        raise errors.ValidationError(f"create({target!r}, ports=): ports= is only for create('local'); a template's "
                                     "machines publish the ports the template lists (zenthros.targets())")
    if idle and (target == LOCAL or target.startswith(POD)):
        raise errors.ValidationError(f"create({target!r}, idle=): idle is for a machine from a template, which "
                                     "zenthros.targets() lists; a container or pod here ends with delete")
    here = target == LOCAL or target.startswith(POD)
    if image is not None and not here:
        raise errors.ValidationError(f"create({target!r}, image=): a template's machines run its image (zenthros.targets()); "
                                     "image= is for create('local') and a pod")
    asks = {key: value for key, value in (("gpu", gpu), ("max_usd_h", max_usd_h), ("download_gb", download_gb),
                                          ("upload_gb", upload_gb)) if value is not None}
    refused = [key for key in asks if here and not (key == "gpu" and target.startswith(POD))]
    if refused:
        raise errors.ValidationError(f"create({target!r}, {'=, '.join(refused)}=): these are for a machine from a template, which "
                                     "zenthros.targets() lists")
    if cpus is not None and not here:
        asks["cpus"] = cpus
    if memory is not None and not here:
        asks["memory_gib"] = bytes_of(memory) / (1 << 30)
    # A machine with idle ends by itself: only a limit asked for applies.
    limit = None if idle and max_lifetime == KEPT_LIFETIME else max_lifetime
    if dry_run:
        from zenthros.remote.options import seconds
        from zenthros.targetlist import plan_create

        return plan_create(target, name=name, cpus=cpus, memory=memory, docker=docker, idle=idle, asks=asks,
                           hours=None if limit is None else seconds(limit, "max_lifetime") / 3600)
    client = hub_client()
    if name:
        found = _find(client, name)
        if found is not None:
            _check_published(name, found.id, ports, docker)
            return _machine(found, target)
    if target.startswith(POD):
        return _create_pod(client, target, name, cpus, memory, image, gpu)
    if target != LOCAL:
        templates, made = _made(client)
        if name and name in made:
            return _from_template(made[name])
        if target in made:
            return _from_template(made[target])
        found = _find(client, target)
        if found is not None:
            return _machine(found)
        if target in templates:
            return _create_from_template(client, target, name, idle, max_lifetime=limit, asks=asks)
        raise errors.ValidationError(f"create({target!r}): not a target of Workspace {client.workspace}; "
                                     "zenthros.targets() lists them")
    fits_docker(cpus, memory, docker)
    default_cpus, default_memory = local_defaults()
    cpus = cpus if cpus is not None else default_cpus
    memory = memory if memory is not None else default_memory
    image = image or local_image(docker)
    lb = LocalBackend.create(image, cpus=cpus, memory=docker_memory(memory), name=f"zenthros-{name}" if name else "",
                             docker=docker, backend_name=name or "", ports=ports)
    try:
        lb.wait_ready(timeout=READY_TIMEOUT)
    except BaseException:
        # Retired first, then the container: never a machine nobody holds.
        try:
            lb.remove()
        except Exception as exc:  # the raise below says what failed first
            print(f"zenthros: could not undo {lb.container}: {exc}", file=sys.stderr)
        raise
    return Machine(name=name or lb.id, id=lb.id, target=LOCAL, container=lb.container, ports=ports)


# The agent's own ports on a machine (zenthros-agent); a Service never has them.
AGENT_PORTS = (9446, 9447)


def _ports(ports):
    """create's ports=, checked: a list of port numbers, as a tuple."""
    if ports is None:
        return ()
    if not isinstance(ports, (list, tuple)):
        raise errors.ValidationError(f"ports={ports!r}: a list of port numbers, ports=[8000]")
    out = []
    for port in ports:
        if isinstance(port, bool) or not isinstance(port, int) or not 0 < port < 65536:
            raise errors.ValidationError(f"ports: {port!r} is not a port number (1-65535)")
        if port in AGENT_PORTS:
            raise errors.ValidationError(f"ports: {port} is the agent's own; a Service listens on another")
        out.append(port)
    return tuple(dict.fromkeys(out))


def _published(backend_id, docker):
    """The ports the container here of backend_id publishes to this
    computer, or None when it has no container here (a VM, a pod)."""
    try:
        code, out = _docker(docker, ["ps", "-a", "--filter", f"label={BACKEND_LABEL}={backend_id}",
                                     "--format", 'ports={{.Label "' + PORTS_LABEL + '"}}'], timeout=60)
    except errors.ValidationError:
        return None
    found = [line[len("ports="):] for line in out.splitlines() if line.startswith("ports=")] if code == 0 else []
    if not found:
        return None
    return {int(p) for p in found[0].split(",") if p.strip().isdigit()}


def _check_published(name, backend_id, ports, docker):
    """Refuse a Service on a container here that does not publish its
    ports: its URL would be the container's own address, which this
    computer may not reach. The ports are set when the container is made."""
    if not ports:
        return
    published = _published(backend_id, docker)
    if published is None:
        return
    missing = [p for p in ports if p not in published]
    if missing:
        raise errors.ValidationError(
            f"{name} does not publish port {', '.join(map(str, missing))} to this computer (its container was made "
            f"without it): zenthros.delete({name!r}), then create('local', name={name!r}, ports={sorted(ports)})")


def _ssh(args, stdin, timeout):
    """Run ssh with the script on its standard input. Returns the exit
    code and what it printed, stdout and stderr together."""
    try:
        done = subprocess.run(args, input=stdin, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                              timeout=timeout, check=False)
    except FileNotFoundError:
        raise errors.ValidationError(f"no ssh at {args[0]!r}: install OpenSSH, or attach(name=...) for the command") from None
    except subprocess.TimeoutExpired:
        return 124, f"ssh did not finish in {timeout} s"
    return done.returncode, done.stdout or ""


def attach(name=None, **kwargs):
    """Connect a machine of yours to the Workspace (zenthros.attaching.attach):
    the two lines to paste on it, or, with host=, over ssh."""
    from zenthros.attaching import attach as attach_machine

    return attach_machine(name, **kwargs)


def delete(machine, docker="docker", wait=False):
    """Retire the machine at the API, then remove its container when it is
    on this computer. A machine with no container here is only retired. One
    made from a template is gone in about a minute: wait=True waits until the
    Workspace no longer has it (one made before then is another that costs)."""
    client = hub_client()
    if isinstance(machine, Machine) and machine.pool:
        _delete_made(client, machine.name, wait)
        return
    if isinstance(machine, Machine) and machine.job:
        client.retire_backend(machine.id)
        client.delete(machine.job)
        return
    key = machine.id if isinstance(machine, (Machine, LocalBackend)) else str(machine)
    templates, made = _made(client)
    if key in made:
        _delete_made(client, key, wait)
        return
    if _auto_template(key, templates):
        rows = (_answered(client.targets) or {}).get("targets") or []
        auto = next((r for r in rows if r.get("name") == key and r.get("auto")), None)
        if auto is not None:
            raise errors.ValidationError(f"{key} was {auto.get('reason') or 'made for the Workspace’s jobs'}: nothing to "
                                         "delete (zenthros jobs shows what runs on it; cancelling a job frees it sooner)")
    # A machine stopped (a This computer after docker stop) is offline, and
    # still the one to delete.
    found = _find(client, key, offline=True)
    if found is None:
        # A join no machine used yet has tokens and no record, so no list shows
        # it: the API finds it, by its name or its id.
        try:
            client.retire_backend(key)
            return
        except errors.NotFound:
            names = sorted(b.name or b.id for b in _backends(client))
            raise errors.NotFound(f"Workspace {client.workspace} has no machine {key!r}; it has {names}") from None
    containers = _containers_here(found.id, docker)
    if containers:
        LocalBackend(client, found.id, containers[0], created=True, docker=docker).remove()
        _say_stopped(found)
        return
    # A pod machine's job, found before the retire: its label names it. A
    # VM is never a pod.
    jobs = [j["metadata"]["name"] for j in client.list_jobs(f"{POD_LABEL}={found.id}")] if found.type == "container" else []
    client.retire_backend(found.id)
    for job in jobs:
        client.delete(job)
    _say_stopped(found)


def _containers_here(backend_id, docker="docker"):
    """The containers on this computer that joined as backend_id (its
    label), running or not; none without docker."""
    try:
        code, out = _docker(docker, ["ps", "-a", "--filter", f"label={BACKEND_LABEL}={backend_id}",
                                     "--format", "{{.Names}}"], timeout=60)
    except errors.ValidationError:
        return []
    return out.split() if code == 0 else []


# How long resize waits for the hub to say the new size: the agent declares
# it on its next heartbeat.
RESIZE_TIMEOUT = 90


def resize(backend, *, cpus=None, memory=None, docker="docker", out=None):
    """This computer's machine backend, given cpus and memory in place: its
    container stays, with its environments. Refused while it runs a job,
    which a smaller limit could end. Returns the machine once the hub says
    its new size."""
    name = backend.name or backend.id
    containers = _containers_here(backend.id, docker)
    if not containers:
        raise errors.ValidationError(f"{name} is not a container on this computer: --cpus and --memory size This "
                                     "computer (--type local); a VM changes size where it runs")
    if backend.running_jobs:
        raise errors.ValidationError(f"{name} runs a job now: change its size once it ends (zenthros jobs)")
    fits_docker(cpus, memory, docker)
    client = hub_client()
    LocalBackend(client, backend.id, containers[0], created=True, docker=docker).resize(
        cpus=cpus, memory=None if memory is None else docker_memory(memory))
    wanted = (backend.cpu if cpus is None else math.ceil(float(cpus)),
              backend.memory_bytes if memory is None else bytes_of(memory))
    waited = 0
    while True:
        found = _find(client, backend.id)
        if found is not None and (found.cpu, found.memory_bytes) == wanted:
            break
        if waited >= RESIZE_TIMEOUT:
            raise errors.WaitTimeout(f"{name}: its container has the new size, but its agent has not said it in "
                                     f"{RESIZE_TIMEOUT} s: see zenthros targets")
        _sleep(2)
        waited += 2
    if out is not None:
        from zenthros import console

        console.show(f"✓ {name}: {found.cpu} CPUs, {found.memory_bytes / (1 << 30):.1f} GiB, its environments as they were", out)
    return Machine(name=name, id=found.id, target=LOCAL, container=containers[0])


def agent_differs(backend, client):
    """Whether backend's agent is of another release than the hub's, as the
    hub's last answer said it (Zenthros-Release)."""
    return bool(backend.agent_version and client.hub_release and backend.agent_version != client.hub_release)


def _installer(client, kind="", runtime=""):
    """The installer line of a join of the hub's, which is given back at
    once: the line has no secret, and what it installs is the hub's
    release."""
    join = client.join_backend("", kind=kind, runtime=runtime)
    client.retire_backend(str(join.get("backendId") or ""))
    return str(join.get("installScript") or "")


def update_lines(client, backend):
    """The lines that update backend's agent where it runs (a VM, or a
    container of a provider), and keep the machine and its jobs: its
    installer again, which restarts a VM's agent; in a container, then its
    agent restarted."""
    if backend.type == "container":
        return [_installer(client).rstrip("\n"), RESTART_AGENT]
    runtime = "containerd" if "containerd" in backend.runtimes else "systemd"
    return [_installer(client, kind="vm", runtime=runtime).rstrip("\n")]


# How long update_agent waits for the hub to hear the new agent.
UPDATE_TIMEOUT = 300


def update_agent(backend, docker="docker"):
    """This computer's machine backend, its agent updated in place to the
    hub's release and started (a stopped one too, after docker stop): its
    container, files and environments stay. Refused while it runs a job,
    which the restart would end. Returns the backend once the hub hears the
    new agent."""
    name = backend.name or backend.id
    if backend.running_jobs:
        raise errors.ValidationError(f"{name} runs a job now: its agent updates once it ends (zenthros jobs), with "
                                     f"zenthros attach {name} --type local")
    client = hub_client()
    container = _containers_here(backend.id, docker)[0]
    # Zenthros's image gets what its runner needs now (local_image); an image
    # of the person's own is left as it is: its runner brings them in a venv.
    _, image = _docker(docker, ["inspect", "--format", "{{.Config.Image}}", container], timeout=60)
    packages = _runner_packages() if image.strip().startswith(LOCAL_IMAGE_REPO + ":") else []
    try:
        LocalBackend(client, backend.id, container, created=True, docker=docker).update(_installer(client), packages)
    except errors.BackendJoinError as err:
        raise errors.BackendJoinError(f"{err}\nMake it again: zenthros detach {name}, then zenthros attach {name} "
                                      "--type local (its environments install again on first use)") from None
    waited = 0
    while True:
        found = _find(client, backend.id)
        if found is not None and found.healthy and found.agent_version == client.hub_release:
            return found
        if waited >= UPDATE_TIMEOUT:
            raise errors.WaitTimeout(f"{name}: its agent was updated, but the hub has not heard it in {UPDATE_TIMEOUT} s: "
                                     "see zenthros targets")
        _sleep(2)
        waited += 2


# A container younger than this may still be joining: a join is good for an
# hour, and its machine is listed only once its agent registered.
ORPHAN_AFTER = datetime.timedelta(hours=1)


def _created(text):
    """docker ps' CreatedAt ("2026-11-20 10:11:12 -0600 CST"), or None."""
    try:
        return datetime.datetime.strptime(" ".join(text.split()[:3]), "%Y-%m-%d %H:%M:%S %z")
    except ValueError:
        return None


def sweep(docker="docker", out=None):
    """Remove the containers create made here for this hub and Workspace
    whose machine the hub no longer has (deleted from elsewhere, or a hub
    made again): Docker would start them again forever. Only on a list the
    hub says holds every machine, those not connected included, and only
    one older than a join's life. Says each one it removed; returns their
    names."""
    try:
        client = hub_client()
        code, listed = _docker(docker, ["ps", "-a", "--filter", f"label={HUB_LABEL}={client.server}",
                                        "--filter", f"label={WORKSPACE_LABEL}={client.workspace}",
                                        "--format", '{{.Names}}\t{{.Label "' + BACKEND_LABEL + '"}}\t{{.CreatedAt}}'],
                               timeout=60)
    except errors.ValidationError:  # no hub, or no docker: no container of one here
        return []
    old = datetime.datetime.now(datetime.timezone.utc) - ORPHAN_AFTER
    here = []
    for line in listed.splitlines() if code == 0 else []:
        container, backend_id, created = (line.split("\t") + ["", ""])[:3]
        made = _created(created)
        if backend_id and made is not None and made < old:
            here.append((container, backend_id))
    if not here:
        return []
    try:
        backends, complete = client.backends_with_offline()
    except errors.ZenthrosError:  # no whole list now: this cleanup on the way removes nothing
        return []
    if not complete:
        return []
    known = {str(b.get("backendId") or "") for b in backends}
    removed = []
    for container, backend_id in here:
        if backend_id in known:
            continue
        code, said = _docker(docker, ["rm", "-f", container], timeout=120)
        if code == 0:
            removed.append(container)
            from zenthros import console

            console.show(f"zenthros: removed the container {container}: its machine {backend_id} is no longer in "
                         f"Workspace {client.workspace}", out or sys.stderr)
    return removed


def _delete_made(client, name, wait):
    """Delete the template's machine name, and say it is on its way, or wait
    until the Workspace no longer has it."""
    client.delete_machine(name)
    if not wait:
        print(f"zenthros: {name} is being deleted: it leaves zenthros targets in about a minute "
              "(machines.delete(..., wait=True) waits for it)", file=sys.stderr)
        return
    deadline = time.monotonic() + DELETE_TIMEOUT
    while name in _made(client)[1]:
        if time.monotonic() >= deadline:
            raise errors.WaitTimeout(f"{name} is still being deleted after {DELETE_TIMEOUT // 60} min: see zenthros targets")
        _sleep(5)
    print(f"zenthros: {name} is gone", file=sys.stderr)


def _say_stopped(backend):
    """A machine detached with jobs running: they fail now (its access is
    gone), and the person is told so (E-13)."""
    running = int(getattr(backend, "running_jobs", 0) or 0)
    if running:
        from zenthros.logging import create_logger

        name = backend.name or backend.id
        create_logger("zenthros.machines", user=True).warning(
            f"{name} had {running} running job{'s' if running != 1 else ''}: "
            f"{'it fails' if running == 1 else 'they fail'} now that {name} is detached")


def default_on():
    """Where a call with no on= runs: configure(on=) or ZENTHROS_ON, else
    this computer."""
    from zenthros.remote.options import settings

    current = settings()
    if current.on not in (None, ""):
        return current.on
    return LOCAL


def python_image(minor):
    """The image a function runs in on a machine that runs images, when the
    call names none: Python of the call's minor, slim (R4)."""
    return f"python:{minor}-slim-bookworm"


def _image_for(default_runtime, image, python):
    """{"image": ...} for a job sent with no image= where jobs run in images
    by default (a template's or attach's containerd, a cluster's pods, which
    run no pod without one): a function's Python, so the machine needs none
    of its own, and a command's this Python's, a shell with it. An
    image named, or a machine whose jobs run on it: nothing."""
    if image or default_runtime not in ("containerd", "kubernetes"):
        return {}
    return {"image": python_image(python or python_minor())}


def image_problem(name, image, runtimes):
    """Why image= does not fit a machine, or "": only one that runs images
    (containerd, a cluster's pods) runs the job in it. One whose runtimes are
    not known here is left to the controller, which checks them again."""
    if image and runtimes and not {"containerd", "kubernetes"} & set(runtimes):
        return f"{name} runs jobs on the machine itself, not in images. Drop image=, or attach a VM with containerd"
    return ""


def _image_fits(name, image, runtimes):
    problem = image_problem(name, image, runtimes)
    if problem:
        raise errors.ValidationError(problem)


def _on_template(name, template, image, python):
    """What a job there takes of its template's runtimes: image= refused where
    none runs (39.1), and one given where a job needs it."""
    template = template or {}
    _image_fits(name, image, template.get("runtimes"))
    return _image_for(template.get("defaultRuntime", ""), image, python)


def _store_runner_packages(client):
    """What a function's runner needs on a machine, for this Workspace's store."""
    from zenthros.remote.call import runner_packages
    from zenthros.remote.options import settings, store_of

    return runner_packages(store_of(settings(), client))


def _with_its_image(client, name, template, image, options, keep, python, ports):
    """A machine of the template running image, for the call or kept. Refused
    before it is made if its hosts cannot read that image."""
    from zenthros import reach

    answer = reach.image(image, template)
    if answer.answer == reach.IMPOSSIBLE:
        raise errors.ValidationError(answer.why)
    _ports_open(name, template, ports)
    sealed = _needs_sealed_store(client, name, template, python, options)
    # Only credentials sealed here need the machine up now.
    booted = sealed and _sealed_here()
    needs = options.get("env_needs") or {}
    packages = [*(_store_runner_packages(client) if python is not None else ()), *(needs.get("packages") or ())]
    wanted = dict(image=image, python=needs.get("python") or python or "", packages=packages)
    # With packages to add it can say no: waited for here, where that reaches the caller.
    machine = (_create_from_template(client, name, None, max_lifetime=KEPT_LIFETIME, **wanted) if keep
               else _create_from_template(client, name, None, PLACED_IDLE, boot=booted or bool(packages), **wanted))
    try:
        extra = _sealed_store(client, machine.name, machine.pool, options) if sealed else {}
    except BaseException:
        if not keep:
            delete(machine)
        raise
    return Placement({"pool": machine.pool, **extra}, made=machine)


def who_reads(name, image):
    """Whether the machines of a target can pull image (reach.image)."""
    from zenthros import reach

    templates, made = _made(hub_client())
    return reach.image(image, templates.get(name) or templates.get(made.get(name, {}).get("template", "")))


def _no_role(container):
    """A container (This computer, a provider's pod) has no cloud role of its
    own to read your bucket with: the call seals it a key."""
    return {"no_role": True} if container else {}


def place(on, options, docker="docker", keep=False, python=None, ports=None, fresh=False):
    """_place, after on= is known (default_on() without it), with the name
    it went to. fresh: the call wants a machine no job ran on
    (on_a_new_machine), never one the Workspace made of a template."""
    if on is None:
        on = default_on()
    placed = _place(on, options, docker=docker, keep=keep, python=python, ports=ports, fresh=fresh)
    placed.name = placed.name or str(getattr(on, "name", "") or getattr(on, "id", "") or on)
    return placed


def on_a_new_machine(placed):
    """placed, as run(fresh=True) needs it: a machine no job ran on. Only a
    template or pool has others to make; a machine made for the call already is."""
    if placed.made is None:
        if placed.options.get("pool") != placed.name:
            raise errors.ValidationError(f"fresh=True: on={placed.name!r} is one machine; a new one comes from a template "
                                         "(zenthros.targets())")
        placed.options["acquire"] = ["Create"]
    return placed


def _place(on, options, docker="docker", keep=False, python=None, ports=None, fresh=False):
    """Where on= sends a call: a machine, a name the Workspace has (a
    machine or a pool), "local" for a container made for the call, sized as
    the function asks, or a template: a machine the Workspace made of it
    that the call can take (_made_choice), else a machine of its pool with
    nothing to do, or a new one, for the call, which the pool ends once idle;
    with keep=True a machine made from it that stays. A machine its pool
    made for the Workspace's jobs, by its name, is its template. Without zenthros-api (an administrator's kubeconfig) a
    name is a pool's. python: the minor a
    call needs there; a template, or a machine made from one, whose pinned
    Python differs is refused before any machine is made. ports: a
    Service's; a container here must publish them, and one made for it
    does. image= is refused on a machine that does not run images."""
    from zenthros.remote.options import local_client, through_hub

    if on == LOCAL:
        # No hub in it, logged in or not: this computer, the local transport.
        # The job's image is the container's.
        return Placement({"client": local_client()}, name=LOCAL)
    if on == "local-k8s":
        raise errors.ValidationError(
            "on='local-k8s' does not exist: a Kubernetes cluster is reached through the hub (zenthros attach NAME "
            "--type kubernetes, then on=NAME), and on='local' runs on this computer with no hub")
    if isinstance(on, str) and not through_hub():
        return Placement({"pool": on})
    image = (options or {}).get("image") or ""
    if isinstance(on, Machine) and on.pool:
        if on.target:
            client = hub_client()
            templates, _ = _made(client)
            template = templates.get(on.target)
            extra = _on_template(on.name, template, image, python)
            _template_fits(client, on.name, template, python, ports, image or extra.get("image", ""))
            if _needs_sealed_store(client, on.name, template, python, options):
                return Placement({"pool": on.pool, **extra, **_sealed_store(client, on.name, on.pool, options)},
                                 one_at_a_time=True)
            return Placement({"pool": on.pool, **extra}, one_at_a_time=True)
        return Placement({"pool": on.pool})
    if isinstance(on, (Machine, LocalBackend, Backend)):
        label = getattr(on, "name", "") or on.id
        extra, one, backend = {}, False, None
        if isinstance(on, LocalBackend):
            # A container here runs jobs as its own processes.
            _image_fits(label, image, ["process"])
        elif through_hub():
            backend = on if isinstance(on, Backend) else next((b for b in _backends(hub_client()) if b.id == on.id), None)
            if image:
                _image_fits(label, image, backend.runtimes if backend is not None else [])
            extra = _image_for(backend.default_runtime if backend is not None else "", image, python)
            one = backend is not None and backend.max_jobs == 1
        _check_published(label, on.id, ports, docker)
        container = (on.type == "container" if isinstance(on, Backend) else
                     isinstance(on, LocalBackend) or on.target == LOCAL or bool(on.container))
        return Placement({"backend": on.id, **_no_role(container), **extra}, one_at_a_time=one,
                         attached=backend is not None and backend.ownership != "Managed")
    name = str(on)
    client = hub_client()
    found = _find(client, name)
    attached = found is not None and found.ownership != "Managed"
    templates, made = _made_lately(client) if attached else _made(client)
    # A machine of a template goes by its name in /backends too: a made one
    # is still its pool, an automatic one its template.
    if found is not None and found.ownership == "Managed" and name not in made and _auto_template(name, templates):
        name, found = _auto_template(name, templates), None
    elif found is None and _auto_template(name, templates):
        name = _auto_template(name, templates)  # ended since it was listed
    if found is not None and name not in made:
        if name in templates:
            raise errors.ValidationError(
                f"on={name!r} is a machine and a template. Rename the machine: zenthros.delete({name!r}), then "
                "attach it with another name")
        _image_fits(name, image, found.runtimes)
        _check_published(name, found.id, ports, docker)
        return Placement({"backend": found.id, **_no_role(found.type == "container"),
                          **_image_for(found.default_runtime, image, python)}, one_at_a_time=found.max_jobs == 1,
                         attached=attached)
    if name in made:
        template, pool = templates.get(made[name].get("template", "")), made[name].get("pool", "")
        extra = _on_template(name, template, image, python)
        _template_fits(client, name, template, python, ports, image or extra.get("image", ""))
        if _needs_sealed_store(client, name, template, python, options):
            return Placement({"pool": pool, **extra, **_sealed_store(client, name, pool, options)}, one_at_a_time=True)
        return Placement({"pool": pool, **extra}, one_at_a_time=True)
    sent = None if keep or fresh else _take(templates, made, name, image)
    if sent is not None:
        try:
            placed = _place(sent.machine, options, docker=docker, python=python, ports=ports)
        except BaseException:
            sent.over = True
            raise
        placed.name, placed.sent = sent.machine, sent
        return placed
    if name in templates:
        # A Container template's machines are their image: one that runs another
        # is a machine of its own, made from the template, with what completes it.
        if image and templates[name].get("machineKind") == "Container":
            return _with_its_image(client, name, templates[name], image, options, keep, python, ports)
        extra = _on_template(name, templates[name], image, python)
        _template_fits(client, name, templates[name], python, ports, image or extra.get("image", ""))
        sealed = _needs_sealed_store(client, name, templates[name], python, options)
        if sealed and not keep and not _sealed_here():
            # The hub's credentials, named: any of the template's machines.
            return Placement({"pool": name, **extra, **_sealed_store(client, name, name, options)})
        if keep or sealed:
            # A call that brings your bucket's credentials needs the machine
            # they are sealed to: made first, and gone with the result. Made
            # for the call alone, it boots now and then ends after
            # PLACED_IDLE with no job, so it does not outlive a caller gone
            # before it deleted it; keep=True is
            # a machine that stays.
            machine = (_create_from_template(client, name, None, max_lifetime=KEPT_LIFETIME) if keep
                       else _create_from_template(client, name, None, PLACED_IDLE, boot=True))
            try:
                extra = {**extra, **(_sealed_store(client, machine.name, machine.pool, options) if sealed else {})}
            except BaseException:
                if not keep:
                    delete(machine)
                raise
            return Placement({"pool": machine.pool, **extra}, made=machine, one_at_a_time=True)
        return Placement({"pool": name, **extra})
    pools = [Pool.from_api(info) for info in client.pools()]
    if any(pool.name == name for pool in pools):
        return Placement({"pool": name})
    raise not_there(client, name, {b.name or b.id for b in _backends(client)} | {p.name for p in pools} | {LOCAL} |
                    set(templates) | set(made))


def _auto_template(name, templates):
    """The template of a machine its pool made for the Workspace's jobs, by
    the name the hub gives it (<template>-auto-<4 hex>), or ""."""
    match = AUTO_NAME.fullmatch(name)
    return match.group(1) if match and match.group(1) in templates else ""


@dataclass
class Sent:
    """A call this process sent to a machine it chose: the hub says the machine
    is taken only some time after, and ten calls in a row went to the first."""

    machine: str
    at: float
    job: str = ""
    # Its result was read, or it was cancelled or never made.
    over: bool = False


# How long the hub may take to say so, and how long a call nobody waited for
# counts as one the machine still has to run.
UNSEEN, SENT_KEPT = 15.0, 3600.0
_sent, _choosing = [], threading.Lock()


def _take(templates, made, name, image):
    """The call sent to the machine _made_choice says, or None."""
    _note_ended(_made_from(templates, made, name, image))
    with _choosing:
        choice = _chosen(templates, made, name, image)
        if not choice:
            return None
        now = time.monotonic()
        _sent[:] = [s for s in _sent if not s.over and now - s.at < SENT_KEPT]
        _sent.append(Sent(choice, now))
        return _sent[-1]


def _just_sent():
    """The calls this process sent lately that it does not know ended."""
    return [sent for sent in list(_sent) if not sent.over and time.monotonic() - sent.at < UNSEEN]


def _note_ended(mine):
    """Note which of them ended, of those on a machine of mine the hub says is
    free. It is asked of the hub, about them all at once: the last of each
    machine, which runs them in turn."""
    free = {machine["name"] for machine in mine if machine.get("ready") or machine.get("idle")}
    last = {sent.machine: sent for sent in _just_sent() if sent.job and sent.machine in free}
    if not last:
        return
    if len(last) == 1:  # on this thread's connection
        ended = [_ended(sent.job) for sent in last.values()]
    else:
        with ThreadPoolExecutor(AT_ONCE) as pool:
            ended = list(pool.map(lambda sent: _ended(sent.job), last.values()))
    for sent, over in zip(last.values(), ended):
        for before in list(_sent) if over else ():
            before.over = before.over or (bool(before.job) and before.machine == sent.machine and before.at <= sent.at)


def _ended(job):
    try:
        return hub_client().job_status(job).phase in TERMINAL_PHASES
    except errors.NotFound:
        return True


def _made_from(templates, made, name, image=""):
    """The machines the Workspace made of template name that take a call there,
    by name: not one that cannot start (its runtime failed, a cap holds it).
    A Container template's machine is its image: a call with another is a
    machine of its own."""
    template = templates.get(name)
    if template is None or (image and template.get("machineKind") == "Container"):
        return []
    return sorted((m for m in made.values() if m.get("template") == name and not m.get("runtimeFailure")
                   and not m.get("held")), key=lambda m: m["name"])


def _made_choice(templates, made, name, image=""):
    """The machine the Workspace made of template name that a call on=name
    takes, or "" for a machine of the template's pool: one with nothing to
    do, else one asleep (the call starts it), else, only when the template
    has no room for another (its workspace-limit counts both), one busy or
    starting, where the call waits its turn: the one with the fewest calls of
    this process to run."""
    _note_ended(_made_from(templates, made, name, image))
    return _chosen(templates, made, name, image)


def _chosen(templates, made, name, image):
    """_made_choice, by what is known here."""
    mine, taken = _made_from(templates, made, name, image), {sent.machine for sent in _just_sent()}
    for takes in (lambda m: m.get("ready"), lambda m: m.get("idle") and not (m.get("allocated") or m.get("provisioning"))):
        for machine in mine:
            if takes(machine) and machine["name"] not in taken:
                return machine["name"]
    if mine and templates[name].get("used", 0) >= templates[name].get("limit", 1):
        waiting = Counter(sent.machine for sent in _sent if not sent.over)
        return min(mine, key=lambda m: (waiting[m["name"]], random.random()))["name"]
    return ""


def made_of(on, image=""):
    """The machines the Workspace made of template on that a map there
    spreads over, a task each in turn ([] for any other on=, or none): the
    template's pool would make others past them."""
    from zenthros.remote.options import through_hub

    if not isinstance(on, str) or not through_hub():
        return []
    return [machine["name"] for machine in _made_from(*_made(hub_client()), on, image)]


def not_there(client, name, listed):
    """The refusal of on=name that nothing listed answers, for a call and a
    dry run: a machine whose agent is away now is said so, with what to do
    about it; else what the Workspace has."""
    found = _find(client, name, offline=True)
    if found is not None:
        return errors.ValidationError(f"on={name!r}: " + offline_remedy(name, found.type, found.id,
                                                                        managed=found.ownership == "Managed"))
    return errors.ValidationError(f"on={name!r}: the Workspace has nothing called that; it has {sorted(listed)} "
                                  "(zenthros.targets())")


def offline_remedy(name, backend_type, backend_id, managed=False):
    """What to do about name, a machine whose agent is not connected now, by
    what it is: a VM is started, a This computer attached again here,
    a provider's container started where it runs; a Zenthros machine comes
    back by itself. Said the same by a call and a dry run."""
    away = f"{name}'s agent is not connected now"
    if managed:
        return f"{away}: a Zenthros machine that is starting or restarting comes back by itself; call again once zenthros targets shows it"
    if backend_type == "vm":
        return (f"{away}: the VM is off or rebooting, or its agent is restarting after an update; start the VM (its agent "
                "reconnects by itself) and call again once zenthros targets shows it")
    if backend_type == "container":
        from zenthros.targetlist import _engine, _local_containers

        try:
            here = backend_id in _local_containers(_engine("docker")[0])
        except errors.ValidationError:  # no Docker here: no This computer either
            here = False
        if here:
            return f"{away}: it is This computer, stopped; zenthros attach {name} --type local starts it"
        return (f"{away}: the container is stopped, or its agent restarted; start it where it runs (its agent reconnects "
                "by itself) and call again once zenthros targets shows it")
    return f"{away}: its agent's pod is not running; it reconnects by itself once it is"
