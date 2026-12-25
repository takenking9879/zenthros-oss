# SPDX-License-Identifier: Apache-2.0

"""The job client for zenthros-api: HTTPS and a bearer token, no zctl, no
kubeconfig. Standard library only.

Every call carries the caller's token and zenthros-api forwards it: what the
client may do is what Kubernetes RBAC grants that token in the Workspace's
namespace. A refusal is Kubernetes' own words.
"""

import base64
import copy
import gzip
import hashlib
import http.client
import json
import math
import os
import shutil
import ssl
import sys
import threading
import time
import urllib.parse
import uuid
import zlib
from dataclasses import dataclass, field

from zenthros import errors
from zenthros.core.storage import S3, BlobStore, kind_of, partial_path
from zenthros.jobs import hubconn, logrecords
from zenthros.jobs import spec as S
from zenthros.jobs.client import JobClient, parse_report_body, parse_report_page, require_job
from zenthros.jobs.handle import JobHandle, status_from_object
from zenthros.jobs.hubconn import Hub
from zenthros.jobs.wire import HEADERS, RELEASE_HEADER, TOOK_HEADER
from zenthros.logging import create_logger

logger = create_logger("zenthros.jobs", user=True)

# LIST_PAGE is how many jobs one GET /jobs asks for; MOST_NEWEST, how many of
# the newest zenthros-api answers at most, as it caps a page.
LIST_PAGE = 200
MOST_NEWEST = 500

# A submit the network lost is sent again, by the same name, this many times
# in all, SUBMIT_BACKOFF seconds apart. SUBMISSION, a nonce on the job, tells
# the job a lost answer created from another one by that name.
SUBMIT_ATTEMPTS = 3
# The API's rate limit answers before doing anything, so any verb is safe to
# send again: this many tries, each waiting what Retry-After says, at most this.
RATE_LIMIT_ATTEMPTS = 4
RATE_LIMIT_MAX_WAIT = 30
# A request waits out a hub restarting, these seconds before each new try
# (Retry-After when the answer says more), about 2 min in all: a new
# controller takes its lease, a gateway or API pod goes or starts. Any
# request waits out a connection refused, which sent nothing; one safe to
# send twice (idempotent) also a connection cut and one of these answers.
# Never a 501. The operator reads the same table
# (operator/pkg/jobcli/testdata/wire.json hub_away_retry).
HUB_AWAY_WAITS = (0.5, 1, 1.5, 2, 3, 5, 5, 10, 10, 15, 15, 15, 15, 15, 15)
HUB_AWAY_STATUSES = frozenset({502, 503, 504})
# After this many seconds of waiting it says so, once.
HUB_AWAY_NOTICE = 5
SUBMIT_BACKOFF = 2.0
# A wait's answer comes in its seconds; this much more is the network's.
WAIT_MARGIN = 15
# How long a wait's first look is for the job's end alone.
FIRST_LOOK = 1
SUBMISSION = "zenthros.ai/submission"
_sleep = time.sleep


@dataclass(frozen=True)
class Said:
    """What a refusal of zenthros-api says: the message of its metav1.Status
    body (else the body itself, else the fallback), the Status's reason,
    which tells refusals of one status apart, and its details ("" and {}
    for another body)."""

    message: str
    reason: str = ""
    details: dict = field(default_factory=dict)


def said(raw, fallback=""):
    """The Said of a refusal's body."""
    try:
        body = json.loads(raw)
        if isinstance(body, dict) and body.get("message"):
            return Said(str(body["message"]), str(body.get("reason") or ""), body.get("details") or {})
    except (json.JSONDecodeError, UnicodeDecodeError, TypeError):
        pass
    text = raw.decode("utf-8", "replace").strip() if isinstance(raw, bytes) else str(raw or "")
    return Said(text or fallback)


def _retry_after(answer):
    """The seconds a 429 says to wait, within the ceiling; None if it says none."""
    value = answer.headers.get("Retry-After") if answer.headers else None
    return min(int(value), RATE_LIMIT_MAX_WAIT) if value and value.isdigit() else None


# A code bundle's name starts so, and the hub moves an inline source of this
# many base64 bytes or more to one (operator/pkg/sourcebundle Prefix and
# MinInlineBytes).
BUNDLE_PREFIX = "zenthros-src-"
MIN_INLINE_BYTES = 8 << 10


def bundle_name(data):
    """The name the hub keeps code under: its whole digest, as
    sourcebundle.Name makes it (operator/pkg/sourcebundle/testdata/name.json
    holds both), which the machine checks the bytes it is given against."""
    return BUNDLE_PREFIX + hashlib.sha256(data).hexdigest()


def _by_digest(code, manifest):
    """The body of a job whose code (Code) goes by its parts: a function of the
    name of the one the hub does not hold ("": none), which goes whole
    (bundles). What is the same on many calls goes by its digest: the SDK's core (about 290 KB),
    a call's project and a command's folder go once to a hub, and the first
    two once to a machine, not again with every call, and an edited project
    does not bring the core with it. A call's own files go inline beside
    them, in no tarball of theirs: its digest is new on every call."""
    kept = {bundle_name(part): part for part in (code.base, code.project, code.files) if part}

    def sent(lacks):
        out = copy.deepcopy(manifest)
        # A job whose client takes its parts has no whole (takes_parts).
        source = out["spec"]["workload"]["template"].setdefault("source", {})
        source.pop("inline", None)
        source.update({key: value for key, value in {
            "pythonPathRefs": [bundle_name(part) for part in (code.base, code.project) if part],
            "ref": code.files and bundle_name(code.files),
            "inline": base64.b64encode(code.overlay).decode(),
            "bundles": [base64.b64encode(kept[lacks]).decode()] if lacks else []}.items() if value})
        return out

    return kept, sent


def _by_parts(code):
    """Whether code (Code, or None) goes by its parts to a hub: a core or a
    folder under 6 KB goes whole, as other code does."""
    return code is not None and max(len(code.base), len(code.files)) >= MIN_INLINE_BYTES * 3 // 4


# The Status reasons that tell zenthros-api's 409s apart (operator
# pkg/jobcli/testdata/wire.json refusals): a name another job holds, and a
# Workspace that keeps its most jobs; any other 409 is a Conflict (a
# machine away, a precondition on another incarnation).
NAME_TAKEN = "AlreadyExists"
WORKSPACE_FULL = "WorkspaceFull"


def refusal(code, raw, fallback=""):
    """The error an answer of zenthros-api that is no success (code, its
    body raw) is: the one place an HTTP refusal is named, by its status and
    its Status's reason; asked again or not only by errors.transient_status
    (the table both sides share, operator/pkg/jobcli/testdata/wire.json).
    Its said is the hub's own words."""
    told = said(raw, fallback)
    err = _refusal(code, told)
    err.said = told.message
    return err


def _refusal(code, told):
    message, details = told.message, told.details
    if code == 401:
        return errors.login_expired(message)
    if code == 403:
        return errors.WorkspaceForbidden(message)
    if code == 404:
        # A job gone only when the Status names a ZenthrosJob, as zctl reads
        # a 404 (operator/pkg/zctl exit.go aboutAJob): a Workspace the hub
        # does not route, or a page that is not the API's, is another thing
        # not there, never a job collected after its TTL.
        if details.get("group") == S.API_VERSION.split("/")[0] and details.get("kind") == S.RESOURCE:
            return errors.JobNotFound(message)
        if details.get("kind") == "configmaps" and str(details.get("name", "")).startswith(BUNDLE_PREFIX):
            return errors.CodeAbsent(message, details["name"])
        return errors.NotFound(message)
    if code == 409:
        if told.reason == WORKSPACE_FULL:
            return errors.WorkspaceFull(message)
        if told.reason == NAME_TAKEN:
            return errors.NameTaken(f"zenthros-api 409: {message}")
        return errors.Conflict(f"zenthros-api 409: {message}")
    if code == 410:
        return errors.LogGone(message)
    if code in (400, 413, 422):
        return errors.ValidationError(message)
    if code == 426:
        return errors.WireMismatch(message)
    if code == 501:
        return errors.NotServed(f"zenthros-api 501: {message}")
    return answered(code, f"zenthros-api {code}: {message}")


def answered(code, message):
    """Any other refusal of code: a TransientError when the one table
    (errors.transient_status) asks it again, else Refused. status is code."""
    cls = errors.TransientError if errors.transient_status(code) else errors.Refused
    err = cls(message)
    err.status = code
    return err


# The process's clients (HTTPJobClient.for_connection): one per server,
# Workspace and CA, with the credential it was made for.
_shared, _shared_lock = {}, threading.Lock()


def forget_shared():
    """Drop the process's clients, so the next call makes one from the
    zenconfig as it is now: login() and logout() change who a context's
    session is. A client still held (a Workspace view) keeps working."""
    with _shared_lock:
        _shared.clear()


def _maybe_created(name, cause):
    """A submit with no answer: the job may be there."""
    lost = errors.TransientError(f"job {name}: {cause}; it may have been created: "
                                 f"zenthros.get({name!r}) finds it if it was")
    lost.job = name
    return lost


class HTTPJobClient(JobClient):
    """Jobs of one Workspace through zenthros-api."""

    transport = "zenthros-api"

    def __init__(self, server, workspace, token, ca_data=None, poll_seconds=2.0, timeout=60.0):
        self.server = server.rstrip("/")
        self.workspace = workspace
        self._token = token if callable(token) else (lambda: token)
        self.poll_seconds = poll_seconds
        self.timeout = timeout
        # The hub's release, as its last answer said (Zenthros-Release).
        self.hub_release = ""
        # What this computer took since the last request, told in the next.
        self._took = {}
        self._said_away = False
        self._ssl = None
        if self.server.startswith("https://"):
            self._ssl = ssl.create_default_context(cadata=ca_data.decode() if isinstance(ca_data, bytes) else ca_data) \
                if ca_data else ssl.create_default_context()
        self._hub = Hub(self.server, self._ssl)

    def credential(self):
        """The token it sends: what nothing written for someone else may hold."""
        return self._token()

    @classmethod
    def from_connection(cls, conn, **kwargs):
        return cls(conn.server, conn.workspace, conn.token, ca_data=conn.ca_data, **kwargs)

    def close(self):
        """Close the connections it keeps to the API; a call after opens one."""
        self._hub.close()

    @classmethod
    def for_connection(cls, conn):
        """The process's one client of conn's server, Workspace and CA, for
        its credential: another credential (a new key, a token refreshed)
        replaces it, which goes when nothing holds it. Every call through it
        reuses its connections (hubconn), where a client per call opened a
        TLS connection each."""
        key = (conn.server, conn.workspace, conn.ca_data)
        with _shared_lock:
            identity, client = _shared.get(key, (None, None))
            if client is None or identity != conn.token.identity:
                client = cls.from_connection(conn)
                _shared[key] = (conn.token.identity, client)
            return client

    def _url(self, path, query=None):
        url = f"{self.server}/v1/workspaces/{urllib.parse.quote(self.workspace, safe='')}{path}"
        if query:
            url += "?" + urllib.parse.urlencode(query)
        return url

    def _open(self, method, url, body=None, timeout=None, idempotent=None, lane="calls", gzip=False, accept=None,
              patience=None, cut=None):
        """The answer (2xx) to one request, its body to read; a refusal
        raised. On this thread's kept connection of lane (hubconn): None, one
        of its own. idempotent: whether sending it twice does what once does,
        so a kept connection the server had closed sends it again; by
        default a GET, PUT or DELETE. gzip: it may come compressed (the job
        list, which zenthros-api compresses and nothing else: a log's
        records come packed by its agent).
        accept: the media type asked for, when it is not JSON.
        patience: the most seconds it waits out a hub restarting, by
        default all of HUB_AWAY_WAITS (a poll waits no longer than its own
        wait, or a wait with a timeout ran past it), and never past a
        hubconn.waiting_until deadline. cut: what may end it from another
        thread (hubconn.Cut)."""
        data = None if body is None else json.dumps(body).encode()
        headers = {**HEADERS, "Authorization": "Bearer " + self._token()}
        took, self._took = self._took, {}
        if took:
            headers[TOOK_HEADER] = ",".join(f"{part}={seconds:.4f}" for part, seconds in took.items())
        if data is not None:
            headers["Content-Type"] = "application/json"
        if gzip:
            headers["Accept-Encoding"] = "gzip"
        if accept:
            headers["Accept"] = accept
        if idempotent is None:
            idempotent = method in ("GET", "PUT", "DELETE")
        # The waits left while the hub restarts, what was waited, and
        # whether the waits ran out.
        away, waited, spent, sent = list(HUB_AWAY_WAITS), [0.0], [False], 0
        patience = hubconn.seconds_left(sum(HUB_AWAY_WAITS) if patience is None else patience)

        def wait_out(at_least=0):
            # Whether it waited before a new try: not once the table's
            # waits, or its patience, are spent.
            seconds = max(away[0], at_least) if away else 0
            if not away or waited[0] + seconds > patience:
                spent[0] = True
                return False
            away.pop(0)
            _sleep(seconds)
            before, waited[0] = waited[0], waited[0] + seconds
            if before < HUB_AWAY_NOTICE <= waited[0] and not self._said_away:
                # Once: a call's wait, log and reports all wait the same hub.
                self._said_away = True
                print(f"zenthros: the hub at {self.server} is not answering (it may be restarting); trying again for "
                      f"up to {round(patience / 60) or 1} min", file=sys.stderr)
            return True

        def given_up(err):
            # Waited out already: a caller does not wait it again.
            err.waited_out, err.resent = spent[0], sent > 1
            return err

        limited = 0
        while True:
            sent += 1
            try:
                answer = self._hub.request(method, url, data, headers, timeout or self.timeout, idempotent, lane, cut)
            except ConnectionRefusedError as err:
                # Nothing was sent: any request waits it out.
                if not wait_out():
                    raise given_up(errors.TransientError(f"zenthros-api at {self.server}: {err}")) from err
                continue
            except (ConnectionResetError, ConnectionAbortedError, ssl.SSLEOFError) as err:
                # Cut as it went: it may have arrived.
                if not (idempotent and wait_out()):
                    raise given_up(errors.TransientError(f"zenthros-api at {self.server}: {err}")) from err
                continue
            except (OSError, http.client.HTTPException) as err:
                raise errors.TransientError(f"zenthros-api at {self.server}: {err}") from err
            if answer.status < 300:
                self._said_away = False
                return answer
            try:
                raw = answer.read()
            except (OSError, http.client.HTTPException) as err:
                self._hub.discard(lane)
                raise errors.TransientError(f"zenthros-api at {self.server}: the answer broke off: {err}") from err
            if answer.status < 400:
                # A redirect is not followed: the token would go along.
                raise errors.ValidationError(f"zenthros-api at {self.server} answered {answer.status} to "
                                             f"{answer.getheader('Location') or 'elsewhere'}: set the server to it")
            if answer.status in HUB_AWAY_STATUSES and idempotent and wait_out(_retry_after(answer) or 0):
                continue
            limited += 1
            wait = _retry_after(answer) if answer.status == 429 else None
            if wait is None or limited == RATE_LIMIT_ATTEMPTS:
                raise given_up(refusal(answer.status, raw, answer.reason)) from None
            _sleep(wait)

    def _call(self, method, path, body=None, query=None, idempotent=None, timeout=None, lane="calls", gzip=False,
              accept=None, patience=None, cut=None):
        with self._open(method, self._url(path, query), body, timeout, idempotent, lane, gzip, accept,
                        patience, cut) as resp:
            self.hub_release = resp.getheader(RELEASE_HEADER) or self.hub_release
            # The network's errors are this client's to name, while the
            # answer is read as when it was asked.
            try:
                raw = resp.read()
                return _gunzip(raw) if _compressed(resp) else raw
            except (OSError, EOFError, zlib.error, http.client.HTTPException) as err:
                # Closed here, it would look read: what is left of it is on
                # the connection.
                self._hub.discard(lane)
                raise errors.TransientError(f"zenthros-api at {self.server}: the answer broke off: {err}") from err

    def _json(self, method, path, body=None, query=None, idempotent=None, timeout=None, lane="calls", gzip=False,
              patience=None):
        raw = self._call(method, path, body, query, idempotent, timeout, lane, gzip, patience=patience)
        try:
            return json.loads(raw)
        except json.JSONDecodeError as err:
            raise errors.TransientError(f"zenthros-api {method} {path}: not JSON: {err}") from err

    def takes_parts(self, code):
        return _by_parts(code)

    def took(self, part, seconds):
        self._took[part] = seconds

    def submit(self, job):
        """Create the job in the Workspace. The Workspace decides the
        namespace; a Job that names none gets it."""
        job = require_job(job)
        manifest = job.to_manifest()
        if not job.namespace:
            manifest["metadata"].pop("namespace", None)
        # A POST whose answer is lost may have created the job: it is sent
        # again by the same name, and a name taken by this very submission
        # is the job, never another job by the same work run twice.
        nonce = uuid.uuid4().hex
        manifest["metadata"].setdefault("annotations", {})[SUBMISSION] = nonce
        kept, sent = _by_digest(job.code, manifest) if _by_parts(job.code) else ((), lambda _: manifest)
        lacks, seen = "", set()
        while True:
            try:
                self._create(job.name, sent(lacks), nonce)
                return JobHandle(job.name, self)
            except errors.CodeAbsent as absent:
                # It says the first it does not hold, and keeps what it is sent.
                lacks = absent.bundle
                if lacks not in kept or lacks in seen:
                    raise
                seen.add(lacks)
                logger.info(f"Job {job.name}: the hub does not hold {lacks}; sending it once")

    def _create(self, name, manifest, nonce):
        """POST manifest, sent again by its name when the answer is lost. Any
        refusal the table calls final (a full Workspace, a job too large) is
        raised as the hub said it, sent once."""
        for attempt in range(1, SUBMIT_ATTEMPTS + 1):
            try:
                # Sent twice, by its nonce, it is one job.
                self._json("POST", "/jobs", manifest, idempotent=True)
                break
            except errors.NameTaken as exc:
                if attempt == 1 and not exc.resent:
                    raise errors.name_taken(name) from exc
                try:
                    mine = self._submitted(name, nonce)
                except errors.TransientError as lost:
                    raise _maybe_created(name, lost) from lost
                if not mine:
                    raise errors.name_taken(name) from exc
                break
            except errors.TransientError as exc:
                if attempt == SUBMIT_ATTEMPTS or getattr(exc, "waited_out", False):
                    raise _maybe_created(name, exc) from exc
                logger.warning(f"Submitting job {name}: {exc}; sending it again by the same name")
                _sleep(SUBMIT_BACKOFF)
        logger.info(f"Submitted job {name} workspace={self.workspace} via {self.server}")

    def _submitted(self, name, nonce):
        """Whether the job named name is the one a submission with nonce
        created. A read that did not answer raises: whose the name is is
        not known."""
        try:
            found = self.job_object(name)
        except errors.JobNotFound:
            return False
        return ((found.get("metadata") or {}).get("annotations") or {}).get(SUBMISSION) == nonce

    def job_status(self, job_id):
        return status_from_object(self.job_object(job_id))

    def job_object(self, job_id):
        return self._json("GET", "/jobs/" + urllib.parse.quote(job_id, safe=""))

    waits_for_change = True

    def _status_since(self, job_id, seen, wait):
        """zenthros-api's wait (GET .../wait): its answer comes when the job
        is other than seen names, or after wait seconds; the first look (seen
        ""), when it ended or saved its results, or after FIRST_LOOK: a short
        call is told of its end in one answer, not of each state before it.
        On a connection of its own lane, so a call of this thread is not held
        behind it; asked again with the same seen after a cut, nothing is
        missed. A hub restarting is waited out for no longer than wait: the
        caller's loop asks again, and its timeout holds."""
        seconds = max(1, int(wait)) if seen else FIRST_LOOK
        query = {"seen": seen} if seen else {"until": "results"}
        answer = self._json("GET", "/jobs/" + urllib.parse.quote(job_id, safe="") + "/wait",
                            query={**query, "timeoutSeconds": str(seconds)},
                            timeout=seconds + WAIT_MARGIN, lane="waits", patience=wait)
        return status_from_object(answer["job"]), answer["seen"]

    def source_of(self, job_id, part=None):
        """Asked apart: zenthros-api keeps a large one out of the job, by reference."""
        return self._json("GET", "/jobs/" + urllib.parse.quote(job_id, safe="") + "/source",
                          query=None if part is None else {"part": str(part)})["inline"]

    def list_jobs(self, selector=""):
        """The Workspace's jobs as stored, optionally those a label selector
        matches. Read a page at a time (limit, continue): one list of a busy
        Workspace held the whole namespace in zenthros-api's memory at once.
        A zenthros-api that does not page answers everything in one. Without
        their code, which source_of asks for."""
        return self._pages(selector)

    def live_jobs(self, selector=""):
        return self._pages(selector, live="true")

    def newest_jobs(self, limit, since=""):
        if limit > MOST_NEWEST:
            return super().newest_jobs(limit, since)
        listed = self._json("GET", "/jobs", query={"newest": str(limit), **({"since": since} if since else {})}, gzip=True)
        return listed["items"], listed["total"]

    def _pages(self, selector, **query):
        items, query = [], {"limit": str(LIST_PAGE), **query}
        if selector:
            query["labelSelector"] = selector
        while True:
            listed = self._json("GET", "/jobs", query=dict(query), gzip=True)
            items.extend(listed.get("items") or [])
            following = (listed.get("metadata") or {}).get("continue") or ""
            if not following:
                return items
            query["continue"] = following

    def backends(self):
        """The backends the Workspace may use, as the Gateway describes them
        (the proto's JSON: unset fields are left out)."""
        return list(self._json("GET", "/backends").get("backends") or [])

    def backends_with_offline(self):
        """The backends the Workspace may use, those whose agent is not
        connected now too (offline), and whether the answer says it holds
        them: only such a list says a machine is gone."""
        answer = self._json("GET", "/backends", query={"offline": "true"})
        return list(answer.get("backends") or []), bool(answer.get("includesOffline"))

    def join_backend(self, name="", kind="", runtime="", python=""):
        """A one-use join (POST /backends): its backend ID and the two steps
        to run where it joins. The second holds the token. name is what the
        Workspace will call it, once; kind is "container" (empty) or "vm",
        a machine the user has, as root; runtime, for a vm, is where its
        jobs run: systemd (empty) or containerd; python, the caller's minor,
        which a vm running its jobs directly installs and a container's
        agent completes its Python to."""
        body = {k: v for k, v in (("name", name), ("type", kind), ("runtime", runtime), ("python", python)) if v}
        # Never sent twice: a second join opens a second token, of the
        # Workspace's 10.
        return self._json("POST", "/backends", body or None, idempotent=False)

    def seal(self, backend, env):
        """env's values as encrypted-payload secrets (the API's JSON) sealed
        to the backend's age keys: only its agent opens them."""
        return list(self._json("POST", "/seal", {"backend": backend, "env": dict(env)}, idempotent=True).get("secrets") or [])

    def retire_backend(self, backend_id):
        """Retire one of the Workspace's Private backends: revoked, then its
        access removed."""
        return self._json("DELETE", "/backends/" + urllib.parse.quote(backend_id, safe=""))

    def machines(self):
        """The templates the Workspace may make machines from, with their
        limit and what it has of each, and its machines (GET /machines)."""
        return self._json("GET", "/machines")

    def create_machine(self, template, name, idle="", boot=False, max_lifetime="", image="", python="", packages=(),
                       gpu="", cpus=None, memory_gib=None, max_usd_h=None, download_gb=None, upload_gb=None):
        """A machine of the Workspace from a template: a pool of one; with
        idle ("30m") one that ends after that long with no job, and with
        boot too one that starts now rather than at its first job. With
        max_lifetime ("24h") it ends that long after it was made, job or no
        job. image, python and packages: on a Container template, the image it
        runs, and what completes it before it takes work. gpu, cpus and
        memory_gib: the least it has, of the template's types. max_usd_h: the
        most it costs an hour. download_gb and upload_gb, on one that rents
        from a market: what it will move."""
        body = {"template": template, "name": name}
        if idle:
            body["idle"] = idle
            if boot:
                body["boot"] = True
        if max_lifetime:
            body["maxLifetime"] = max_lifetime
        if image:
            body["image"] = image
        if python:
            body["python"] = python
        if packages:
            body["packages"] = list(packages)
        if gpu:
            body["gpu"] = gpu
        for key, value in (("cpus", cpus), ("memory", memory_gib), ("maxUsdH", max_usd_h)):
            if value is not None:
                body[key] = value
        # Whole GB, as the hub keeps them.
        for key, value in (("downloadGB", download_gb), ("uploadGB", upload_gb)):
            if value is not None:
                body[key] = math.ceil(value)
        # Never sent twice: the second is a 409 for the name the first made.
        return self._json("POST", "/machines", body, idempotent=False)

    def delete_machine(self, name):
        return self._json("DELETE", "/machines/" + urllib.parse.quote(name, safe=""))

    def targets(self):
        """Where the Workspace can run (GET /targets): its backends, pools,
        templates and machines, each with its status, how many are
        available, one machine's CPU and memory and its price; and what
        the caller may make (can)."""
        return self._json("GET", "/targets")

    def offers(self, **filters):
        """What the Workspace's templates make machines of, each type in each
        place with its price, cheapest first (GET /offers): filters are its
        query (template, region, gpu, gpus, cpus, memory, maxUsdH, spot,
        limit), each left out when None. live asks the providers now, with
        minDownMbps, minUpMbps, downloadGB, uploadGB and hours."""
        query = {key: str(value).lower() if isinstance(value, bool) else str(value)
                 for key, value in filters.items() if value is not None}
        return self._json("GET", "/offers", query=query or None)

    def spend(self):
        """What the Workspace's machines spent today and cost per hour now,
        and each cap over them with what it leaves (GET /spend)."""
        return self._json("GET", "/spend")

    def costs(self, since):
        """What each job made since since (RFC 3339) cost, as job_cost
        counts one, in one ask (GET /costs)."""
        return self._json("GET", "/costs", query={"since": since})

    def pools(self):
        """The pools the Workspace may name in a job, by name."""
        return list(self._json("GET", "/pools").get("pools") or [])

    def cancel(self, job_id):
        self._json("POST", "/jobs/" + urllib.parse.quote(job_id, safe="") + "/cancel", idempotent=True)

    def delete(self, job_id, uid=None):
        """Remove the job; with uid, only that incarnation of it: the API
        hands Kubernetes the precondition, and a job by that name that is
        another answers a Conflict and stays."""
        body = {"kind": "DeleteOptions", "apiVersion": "v1", "preconditions": {"uid": uid}} if uid else None
        self._json("DELETE", "/jobs/" + urllib.parse.quote(job_id, safe=""), body)

    def logs(self, job_id, tail=None):
        """The end of the job's log: its last 512 KiB from the start of a
        line, or its last tail lines; what it leaves out said on a line."""
        query = {"tail": str(int(tail))} if tail is not None else None
        raw = self._call("GET", "/jobs/" + urllib.parse.quote(job_id, safe="") + "/logs", query=query,
                         accept=logrecords.CONTENT_TYPE)
        try:
            return logrecords.read_text([raw])
        except logrecords.Broken as err:
            raise errors.TransientError(f"the log of {job_id} broke off: {err}") from err

    def whole_log(self, job_id, after=None):
        """All of the job's log its machine keeps (up to 50 MiB), the first
        line saying what is left out; after a Position, all of it from right
        after it."""
        query = {"after": after.cursor, "handle": after.handle} if after is not None and after.cursor else {"history": "all"}
        raw = self._call("GET", "/jobs/" + urllib.parse.quote(job_id, safe="") + "/logs", query=query,
                         accept=logrecords.CONTENT_TYPE, timeout=600)
        try:
            return logrecords.read_text([raw])
        except logrecords.Broken as err:
            raise errors.TransientError(f"the log of {job_id} broke off: {err}") from err

    def follow_logs(self, job_id, after=None, tail=None):
        """The followed log as a process would give it (zctl logs --watch):
        iterate .stdout for lines; wait() when it ends; terminate() to stop.
        It starts from the end of the log (or its last tail lines), or right
        after the Position after a stream before it left in its .position."""
        query = {"follow": "1"}
        if after is not None and after.cursor:
            query.update(after=after.cursor, handle=after.handle)
        elif tail is not None:
            query["tail"] = str(int(tail))
        url = self._url("/jobs/" + urllib.parse.quote(job_id, safe="") + "/logs", query)
        # A followed log stays open as long as the job runs, on a connection
        # of its own.
        return _LogStream(self._open("GET", url, timeout=3600, lane=None, accept=logrecords.CONTENT_TYPE), after)

    def reports(self, job_id):
        found, after = [], 0
        while True:
            page, more = self.reports_after(job_id, after)
            found.extend(page)
            if not more or not page or page[-1].arrival <= after:
                return found
            after = page[-1].arrival

    def reports_after(self, job_id, after=0, wait=0, cut=None):
        path = "/jobs/" + urllib.parse.quote(job_id, safe="") + "/reports"
        query, held = {"after": str(int(after))} if after else {}, {}
        if wait:
            query["timeoutSeconds"] = str(int(wait))
            held = {"timeout": wait + WAIT_MARGIN, "patience": wait, "cut": cut}
        return parse_report_page(job_id, self._call("GET", path, query=query or None, **held).decode())

    def latest_reports(self, job_id):
        path = "/jobs/" + urllib.parse.quote(job_id, safe="") + "/reports/latest"
        return parse_report_body(job_id, self._call("GET", path).decode())


    @property
    def info(self):
        """The Workspace as zenthros-api describes it: its store, the store's
        region, where jobs reach it. Asked once."""
        if not hasattr(self, "_info"):
            self._info = json.loads(self._call("GET", ""))
        return self._info

    @property
    def store(self):
        """The Workspace's call store (<root>/<workspace>), "" if the API has
        none."""
        return self.info.get("store") or ""

    def store_access(self, backend=""):
        """(env, secrets) a job needs for the Workspace's store: its region
        and the endpoint jobs reach it at, and for a machine named (one
        without a role of its own) the store's credentials, if the hub gives
        them: the controller seals them to the machine the job goes to as it
        sends it, and renews them while the job runs (secret type
        zenthros-store). Nothing is asked per call. A pool's machines read
        the store with their own role."""
        info = self.info
        env = {}
        if kind_of(info.get("store", "")) == S3:
            if info.get("storeRegion"):
                env["AWS_REGION"] = info["storeRegion"]
            if info.get("storeJobEndpoint"):
                env["AWS_ENDPOINT_URL"] = info["storeJobEndpoint"]
        if not backend or not info.get("storeCredentials"):
            return env, []
        return env, [S.SecretSource(type=S.STORE_SOURCE, materialization=S.Materialization(mode="env", env_name=name))
                     for name in S.STORE_SOURCE_ENVS]

    def presign(self, uri, method, after="", size=None):
        """A URL the API signed for one object of the Workspace's store, or
        with method LIST for a page of the keys under the prefix uri, from
        the store's continuation token after. A PUT says its size: the
        signature holds the store to it, and the API signs none over its
        limit."""
        body = {"uri": uri, "method": method}
        if after:
            body["after"] = after
        if size is not None:
            body["size"] = size
        return self._json("POST", "/objects/presign", body, idempotent=True)

    def secrets(self):
        """The Workspace's secrets: [{"name", "updatedAt"}], never a value."""
        return list(self._json("GET", "/secrets").get("secrets") or [])

    def set_secret(self, name, value):
        """Set (or replace) a Workspace secret. The value goes to the API in
        the request's body, never its URL, and does not come back."""
        return self._json("PUT", "/secrets/" + urllib.parse.quote(name, safe=""), {"value": value})

    def delete_secret(self, name):
        return self._json("DELETE", "/secrets/" + urllib.parse.quote(name, safe=""))

    def accounts(self):
        """The accounts the Workspace's machines may be made in, never a key:
        {"accounts": [...], "providers": those one can be added of}."""
        return self._json("GET", "/accounts")

    def set_account(self, provider, **given):
        """Add the Workspace's own account with provider, by its key= or its
        accountId=, as the provider asks (accounts()["providers"]). Given
        again, a key takes the place of the one before, and an ID has its
        checks run now. A key goes in the request's body and does not come
        back."""
        return self._json("PUT", "/accounts/" + urllib.parse.quote(provider, safe=""), given)

    def delete_account(self, provider):
        return self._json("DELETE", "/accounts/" + urllib.parse.quote(provider, safe=""))

    def job_cost(self, name):
        """What the job cost so far, as the API counts it (see call.cost())."""
        return self._json("GET", f"/jobs/{urllib.parse.quote(name, safe='')}/cost")

    def whoami(self):
        """Who Kubernetes says this token is: username, groups."""
        with self._open("GET", f"{self.server}/v1/whoami") as resp:
            return json.loads(resp.read())


def _sealed_source(ref):
    payload = ref.get("encryptedPayload") or {}
    where = ref.get("materialization") or {}
    return S.SecretSource(
        type=ref.get("type", ""),
        encrypted_payload=S.EncryptedPayload(ciphertext=payload.get("ciphertext", ""), key_id=payload.get("keyId", ""),
                                             recipients=list(payload.get("recipients") or [])),
        materialization=S.Materialization(mode=where.get("mode", ""), env_name=where.get("envName", ""),
                                          path=where.get("path", "")))


def _compressed(response):
    return (response.getheader("Content-Encoding") or "").lower() == "gzip"


def _gunzip(raw):
    # gzip.decompress, out of reach of the calls whose argument gzip= is
    # named like the module.
    return gzip.decompress(raw)


def _pieces(response):
    """An answer's bytes as each piece comes."""
    while chunk := response.read1(1 << 16):
        yield chunk


class _LogStream:
    def __init__(self, response, after=None):
        self._response = response
        self._ended = threading.Event()
        self._closed = False
        self._text = logrecords.Text(after)
        self.stdout = self._lines()

    @property
    def position(self):
        """Where the next stream goes on: right after what this one gave."""
        return self._text.position

    def _lines(self):
        try:
            yield from logrecords.follow_lines(_pieces(self._response), self._text)
        except (OSError, ValueError, http.client.HTTPException):
            # The stream broke off (a cut mid-chunk, a piece that is not a
            # record): the next one goes on from where this one was.
            self._text.broke()
            return
        except AttributeError:
            # http.client, closed by terminate() from another thread mid-read,
            # reads from a file it already dropped. That is the end we asked
            # for; anything else is a bug and propagates.
            if not self._closed:
                raise
        finally:
            self._ended.set()
            # Closed by the thread that reads it: it holds the buffer's lock.
            self._response.close()

    def poll(self):
        return 0 if self._ended.is_set() else None

    def wait(self, timeout=None):
        """Until the log ends, for at most timeout; then it is stopped. A
        followed log may outlive its job (an attempt on a machine that is
        gone), so this never waits on the server."""
        if not self._ended.wait(timeout or 0):
            self.terminate()
        return 0

    def terminate(self):
        self._closed = True
        # close() would wait for the buffer's lock, which the reading thread
        # holds while it waits on the server: ending that read instead has
        # the reader close the response.
        sock = getattr(getattr(getattr(self._response, "fp", None), "raw", None), "_sock", None)
        if sock is not None and hubconn.end_read(sock):
            return
        self._response.close()


class PresignedBlobStore(BlobStore):
    """put/get on the Workspace's call store with URLs zenthros-api signs: no
    cloud credentials on this side. The bearer token goes to the API only;
    the store sees the signed URL and nothing else."""

    def __init__(self, client):
        self._client = client

    def _object(self, uri, method, payload=None, length=None, into=None, after=""):
        if method == "PUT" and length is None:
            length = len(payload)
        signed = self._client.presign(uri, method, after, size=length)
        # A file is streamed: http.client knows no length of its own for it.
        headers = {} if length is None else {"Content-Length": str(length)}
        for name, values in (signed.get("headers") or {}).items():
            headers[name] = ", ".join(values) if isinstance(values, list) else values
        store = _store_of(signed["url"])
        try:
            answer = store.request(signed.get("method") or method, signed["url"], payload, headers, self._client.timeout, idempotent=True)
            if 200 <= answer.status < 300:
                if into is None:
                    return answer.read()
                shutil.copyfileobj(answer, into, 1 << 20)
                if answer.length:  # read a piece at a time, a body cut short only ends
                    raise http.client.IncompleteRead(b"", answer.length)
                return None
            answer.read()
        except (OSError, http.client.HTTPException) as err:
            store.discard("calls")
            raise errors.TransientError(f"store {method} {uri}: this computer cannot reach "
                                        f"{urllib.parse.urlsplit(signed['url']).netloc}: {err}") from None
        # The store's "not there": a read raises it, a delete has nothing to do.
        if answer.status == 404 and method in ("GET", "DELETE"):
            if method == "GET":
                raise FileNotFoundError(uri)
            return None
        # Never the URL: its signature is a credential.
        raise answered(answer.status, f"store {method} {uri}: {answer.status} {answer.reason}")

    def put(self, uri, payload):
        self._object(uri, "PUT", bytes(payload))
        return uri

    def get(self, uri):
        return self._object(uri, "GET")

    def put_file(self, uri, path):
        """PUT a local file, read as it is sent rather than held whole."""
        with open(path, "rb") as fh:
            self._object(uri, "PUT", fh, length=os.fstat(fh.fileno()).st_size)
        return uri

    def get_file(self, uri, path):
        """GET an object into a local file, written as it arrives rather than
        held whole; the file appears only once complete."""
        partial = partial_path(path)
        try:
            with open(partial, "wb") as fh:
                self._object(uri, "GET", into=fh)
            os.replace(partial, path)
        finally:
            if os.path.exists(partial):
                os.remove(partial)
        return path

    def delete(self, uri):
        """DELETE one object; one already gone is no error."""
        self._object(uri, "DELETE")

    def ls(self, prefix):
        """Every object under prefix: signed ListObjectsV2 pages, each signed
        for the same prefix, until the store says there is no more."""
        found, after = [], ""
        while True:
            objects, after = _listing_page(self._object(prefix, "LIST", after=after), prefix)
            found.extend(objects)
            if not after:
                return found


_stores, _stores_lock = {}, threading.Lock()


def _store_of(url):
    """The connections to the store a signed url is of: a TLS handshake for
    each object took longer than most objects."""
    origin = "://".join(urllib.parse.urlsplit(url)[:2])
    with _stores_lock:
        if origin not in _stores:
            _stores[origin] = Hub(origin, ssl.create_default_context() if origin.startswith("https:") else None)
        return _stores[origin]


def _listing_page(raw, prefix):
    """(objects, next token) of a ListObjectsV2 answer; token "" at the end."""
    import datetime
    import xml.etree.ElementTree as ET

    from zenthros.core.storage import StoredObject

    scheme_bucket = "/".join(prefix.split("/", 3)[:3])
    try:
        root = ET.fromstring(raw)
    except ET.ParseError as err:
        raise errors.TransientError(f"store listing of {prefix}: not a listing: {err}") from None

    def child(node, name):
        for item in node:
            if item.tag.rsplit("}", 1)[-1] == name:
                return item.text or ""
        return ""

    objects = []
    for item in root:
        if item.tag.rsplit("}", 1)[-1] != "Contents":
            continue
        stamp = child(item, "LastModified")
        modified = datetime.datetime.fromisoformat(stamp.replace("Z", "+00:00")) if stamp else None
        objects.append(StoredObject(f"{scheme_bucket}/{child(item, 'Key')}", int(child(item, "Size") or 0), modified, child(item, "ETag")))
    more = child(root, "IsTruncated") == "true"
    return objects, child(root, "NextContinuationToken") if more else ""
