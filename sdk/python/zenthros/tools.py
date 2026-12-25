# SPDX-License-Identifier: Apache-2.0

"""What an agent or a script asks of Zenthros: short dictionaries, the same for
`--json` and for MCP. An agent starts a test and goes on working, and later
reads a few lines, not a whole log.

    run       starts it and returns; a snapshot of the code by default for an agent
    status    state, exit code, reason, what it waits for, where a failure came
              from, how long, what it cost, what it left
    jobs      the jobs, newest first, each with what it waits for or where its
              failure came from, how long it took and what it cost
    logs      only the lines asked for
    cancel    only what its session started (a person: anything of theirs)
    targets   where it can run, with what it costs
    offers    what its templates' machines cost, cheapest first
    debug     a job, its machine, its log's end and the versions, its keys
              hidden: what someone looking into a failure needs

exit_code tells a test that failed (1) from a machine that did (none, with a
reason). Retrying is the caller's decision: nothing here retries in secret.
"""

import datetime
import hashlib
import json
import os
import platform
import re
import time

from zenthros import agents, cache, config, contracts, errors, machines, redact, spending, targetlist
from zenthros import env as environments_of
from zenthros.jobs.handle import (
    CANCELLED,
    FAILED,
    QUEUED,
    SUCCEEDED,
    TERMINAL_PHASES,
    output_of,
    ran,
    runs_of,
    status_from_object,
    template_of,
)
from zenthros.jobs.wire import WIRE, sdk_version
from zenthros.pipeline import PIPELINE_LABEL, STEP_LABEL
from zenthros.remote import call as remote_call
from zenthros.remote import carried, ending
from zenthros.remote import snapshot as code_snapshot
from zenthros.remote.callformat import RESULT_REPORT
from zenthros.remote.options import blob_store, client_of_job, job_client, project_clients, settings
from zenthros.view import Backend

# An agent's run ends even if the agent forgets it, and its record lasts while
# it works on what the run said.
AGENT_TIMEOUT = 2 * 3600
AGENT_KEEP_FOR = "7d"
MAX_ARTIFACTS = 20
DEFAULT_TAIL = 2000
DEFAULT_LIMIT = 100
# What debug gathers: the log's last lines, each cut to a size, and the
# most its file holds.
DEBUG_LOG_LINES = 200
DEBUG_LINE_CHARS = 2048
DEBUG_MAX_BYTES = 512 << 10


def _state(phase):
    return str(phase or QUEUED).lower()


def _took(obj):
    """Seconds the job ran, from its first run's start: a run again after a
    lost machine or a failed process counts from the first."""
    started, ended = ran(obj)
    if started is None:
        return None
    return int((ended or time.time()) - started)


def _runs(client, obj):
    """runs_of(obj), each machine by its name."""
    runs = runs_of(obj)
    names = _machine_names(client) if runs else None
    for run in runs:
        run["machine"] = (names or {}).get(run["machine"], run["machine"])
    return runs


def _to_allow(name):
    return f"zenthros agent allow {name} --max-machines 3"


def _allowance(target):
    if not target.costs or target.name in agents.allowed():
        return {"allowed": True}
    return {"allowed": False, "to_allow": _to_allow(target.name)}


def environments():
    """This project's environments, and which is in use."""
    return {"environments": environments_of.to_rows(environments_of.list())}


def cache_entries():
    """What ran and need not run again, and whether each entry is good."""
    return {"entries": cache.ls()}


def spend():
    """What the Workspace's machines spent today and cost per hour now, and
    each cap over them with what it leaves a new machine."""
    return spending.spend().to_dict()


def targets():
    """One row per place, whether your agents may use it, how you let them, and
    the environments that run there."""
    found = environments_of.list()
    built = [env.name for env in found if env.build]
    published = [env.name for env in found if env.published]
    return [{**row.to_dict(), **_allowance(row),
             "environments": built if row.name == machines.LOCAL else published}
            for row in targetlist.targets()]


def offers(template=None, region=None, cpu=None, memory=None, gpu=None, max_usd_h=None, spot=None, limit=20, live=False,
           min_down_mbps=None, min_up_mbps=None, download_gb=None, upload_gb=None, hours=None):
    """What the Workspace's templates make machines of, cheapest first, each
    with its hardware and price an hour, or the hosts for rent now
    (zenthros.offers)."""
    from zenthros.offerlist import offers as offers_of

    return offers_of(template, region=region, cpu=cpu, memory=memory, gpu=gpu, max_usd_h=max_usd_h, spot=spot, limit=limit, live=live,
                     min_down_mbps=min_down_mbps, min_up_mbps=min_up_mbps, download_gb=download_gb, upload_gb=upload_gb,
                     hours=hours).to_dict()


def _running_there(client, target):
    return len(client.live_jobs(f"{agents.TARGET}={target}"))


def _gatekeep(row, client):
    """A session's job on what costs money needs your word, and fits its limit."""
    if not row.costs:
        return
    allowance = agents.allowed().get(row.name)
    if allowance is None:
        raise errors.ValidationError(f"{row.name} costs {targetlist.price_text(row.price)} and your agents may not use it "
                                     f"yet. To allow it: {_to_allow(row.name)}")
    limit = allowance.get("max_machines")
    if limit and _running_there(client, row.name) >= limit:
        raise errors.ValidationError(f"{row.name} already has {limit} job(s) of your agents under way, the most you allow "
                                     f"at a time: wait for one to end, cancel one, or raise it with zenthros agent allow "
                                     f"{row.name} --max-machines N")


def run(command, on=None, snapshot=None, timeout=None, keep=False, dry_run=False, name=None, code_dir=".", image="",
        cpu=None, memory=None, gpu=None, session="", env="", fresh=False):
    """Start command, and return without waiting. A session is an agent's: a
    snapshot by default, a time limit, and your word before anything that
    costs."""
    return started(command, on=on, snapshot=snapshot, timeout=timeout, keep=keep, dry_run=dry_run, name=name,
                   code_dir=code_dir, image=image, cpu=cpu, memory=memory, gpu=gpu, session=session, env=env,
                   fresh=fresh)[1]


def started(command, on=None, snapshot=None, timeout=None, keep=False, dry_run=False, name=None, code_dir=".", image="",
            cpu=None, memory=None, gpu=None, session="", env="", fresh=False):
    """run(), with the call it started (None for a dry run): the command line
    waits on that one, whose log nobody has printed yet."""
    snapshot = bool(session) if snapshot is None else snapshot
    options = dict(code_dir=code_dir, image=image, env=env or None, cpu=cpu, memory=memory, gpu=gpu, keep=keep, name=name,
                   keep_for=AGENT_KEEP_FOR if session else None)
    if timeout is None and session:
        timeout = AGENT_TIMEOUT
    row = next((found for found in targetlist.targets() if found.name == on), None) if on else None
    if dry_run:
        plan = remote_call.run(command, on=on, dry_run=True, timeout=timeout, **options)
        return None, {**plan.to_dict(), "allowed": row is None or _allowance(row)}
    labels = {agents.SESSION: session, agents.TARGET: on} if session and on else {agents.SESSION: session} if session else None

    def start():
        return remote_call.run(command, on=on, snapshot=snapshot, timeout=timeout, labels=labels, fresh=fresh, **options)

    if session and row is not None and row.costs:
        with agents.turn():
            _gatekeep(row, job_client())
            call = start()
    else:
        call = start()
    answer = {"job": call.name, "state": _state(QUEUED), "on": on or "local"}
    notes = getattr(call, "code_notes", None)
    if notes:
        answer.update(code=notes[code_snapshot.CODE_SHA256], base=notes[code_snapshot.CODE_BASE],
                      dirty=notes[code_snapshot.CODE_DIRTY] == "true")
    if row is not None and row.untrusted_host:
        answer["warnings"] = [f"{row.name} runs on a third party's host: its owner can read your code and its data"]
    return call, answer


def _artifacts(client, prefix):
    """What the job left where its outputs go, the first few. The store may be
    out of reach from here: the job's status still answers."""
    try:
        found = blob_store(prefix, settings(), client).ls(prefix.rstrip("/") + "/")
    except (OSError, NotImplementedError, errors.ZenthrosError) as exc:
        return None, str(exc).splitlines()[0] if str(exc) else type(exc).__name__
    folder = prefix.rstrip("/") + "/"
    kept = [item.uri for item in found if remote_call.is_output(item.uri[len(folder):])]
    return kept[:MAX_ARTIFACTS], None


def _log_text(client, name, tail):
    """The log's last tail lines, read as call.logs() reads them
    (savedlogs.end_of_log)."""
    from zenthros.remote import savedlogs

    return savedlogs.end_of_log(client, name, tail)


def status(name):
    """A job, in one short dictionary."""
    client = client_of_job(name)
    obj = client.job_object(name)
    meta, stored = obj.get("metadata") or {}, obj.get("status") or {}
    read = status_from_object(obj)
    notes = meta.get("annotations") or {}
    answer = {"job": name, "state": _state(read.phase), "exit_code": read.exit_code, "reason": read.reason,
              "message": read.message, "took_s": _took(obj), "code": notes.get(code_snapshot.CODE_SHA256),
              "machine": (stored.get("lease") or {}).get("backendID"), "runs": _runs(client, obj)}
    for key, value in (("waiting_for", read.waiting_for), ("cause", read.cause)):
        if value:
            answer[key] = value
    if read.phase not in TERMINAL_PHASES and ending.threads_left(read):
        # Its function returned, and left these running: its value is in.
        answer["threads_left"] = ending.threads_left(read)
    labels = meta.get("labels") or {}
    for key, label in (("pipeline", PIPELINE_LABEL), ("step", STEP_LABEL), ("cache_key", cache.KEY_LABEL)):
        if labels.get(label):
            answer[key] = labels[label]
    if read.phase in TERMINAL_PHASES:
        reason = _runner_reason(client, name)
        if reason:
            answer["reason"], answer["message"] = reason
        raw = client.job_cost(name)
        answer["cost_usd"] = (raw or {}).get("cost")
        prefix = output_of(obj)
        if prefix:
            answer["artifacts"], problem = _artifacts(client, prefix)
            if problem:
                answer["artifacts_error"] = problem
    return answer


def _runner_reason(client, name):
    """(code, what it says) a function's own run ended with (OUTPUT_CONTRACT),
    from what the runner reported; None for the others."""
    try:
        views = client.latest_reports(name)
    except errors.ZenthrosError:
        return None
    for view in views:
        said = view.payload.get(contracts.REPORT)
        if isinstance(said, dict) and said.get("reason"):
            return said["reason"], said.get("message", "")
    return None


def jobs(limit=DEFAULT_LIMIT, cursor=0, today=False):
    """The jobs here and in your Workspace, newest first, each with how long
    it ran (took_s) and what it cost (cost_usd: None where nothing prices
    it, as on this computer). today: only the ones made today, since UTC
    midnight as spend counts the machines' day, and what the jobs and the
    Workspace's machines spent (today)."""
    clients = project_clients()
    midnight = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT00:00:00Z")
    found, total, unreachable, machine_of, client_of, refusals = [], 0, [], {}, {}, []
    for client in clients:
        try:
            # The page is among each place's newest.
            listed, there = client.newest_jobs(cursor + limit, midnight if today else "")
            names = _machine_names(client)
        except errors.ZenthrosError as err:
            unreachable.append(f"{client.transport}: {err}")
            refusals.append(err)
            continue
        found += listed
        total += there
        for obj in listed:
            backend = ((obj.get("status") or {}).get("lease") or {}).get("backendID") or ""
            machine_of[id(obj)] = names.get(backend, backend) if names is not None else client.place_name
            client_of[id(obj)] = client
    if len(refusals) == len(clients):
        # No place answered: that is no list of jobs, not an empty one.
        raise refusals[0]
    found.sort(key=lambda obj: str((obj.get("metadata") or {}).get("creationTimestamp") or ""), reverse=True)
    page = found[cursor:cursor + limit]
    if any(cache.PARTS_ANNOTATION in ((obj.get("metadata") or {}).get("annotations") or {}) for obj in page):
        # A job sent with cache= and read by nobody enters when it is seen.
        cache.notice_finished(page, cache.homes_here())
    # What the page's jobs cost, one ask to each place they are on that
    # prices them: the jobs it made since the oldest one shown, or since
    # midnight for today's, beside what the Workspace's machines spent.
    places = {id(c): c for c in (client_of[id(obj)] for obj in page)}
    if today:
        places.setdefault(id(clients[0]), clients[0])
    cost_of, day = {}, None
    for client in places.values():
        shown = [str((obj.get("metadata") or {}).get("creationTimestamp") or "") for obj in page if client_of[id(obj)] is client]
        answer = client.costs(midnight if today else min(shown))
        if answer is None:
            continue
        cost_of.update(_job_costs(answer))
        if today and client is clients[0]:
            day = {"since": answer["since"], "jobs_usd": answer["total"], "unpriced": answer["unpriced"],
                   "machines_usd": spending.Spend.from_api(client.spend()).today}
    rows = []
    for obj in page:
        read = status_from_object(obj)
        meta = obj.get("metadata") or {}
        labels, notes = meta.get("labels") or {}, meta.get("annotations") or {}
        template = template_of(obj)
        rows.append({"job": meta.get("name"), "state": _state(read.phase), "exit_code": read.exit_code,
                     "reason": read.reason, "created": meta.get("creationTimestamp"), "machine": machine_of[id(obj)],
                     "took_s": _took(obj), "cost_usd": cost_of.get(meta.get("name")),
                     "function": notes.get(remote_call.FUNCTION, ""),
                     "tasks": int((template.get("distribution") or {}).get("count") or 1),
                     "threads_left": "" if read.phase in TERMINAL_PHASES else ending.threads_left(read),
                     **({"waiting_for": read.waiting_for} if read.waiting_for else {}),
                     **({"cause": read.cause} if read.cause else {}),
                     **({"map": labels[remote_call.MAP_GROUP], "map_size": int(notes.get(remote_call.MAP_SIZE) or 0)}
                        if labels.get(remote_call.MAP_GROUP) else {}),
                     **({"pipeline": labels[PIPELINE_LABEL], "step": labels.get(STEP_LABEL, "")} if labels.get(PIPELINE_LABEL) else {})})
    answer = {"jobs": rows, "total": total, "next_cursor": cursor + limit if cursor + limit < total else None}
    if day:
        answer["today"] = day
    return {**answer, "unreachable": unreachable} if unreachable else answer


def _job_costs(answer):
    """Each job's cost by its name, of a /costs answer (None where nothing
    prices it)."""
    return {view["job"]: view.get("cost") for view in answer.get("jobs") or ()}


def _machine_names(client):
    """Each machine's name by its backend ID, from one read of the
    Workspace's backends, the stopped ones too (a job's machine may be off
    now); None for a client that runs on one place of its own (on="local")."""
    if client.transport == "local":
        return None
    listed, _ = client.backends_with_offline()
    return {b.id: b.name or b.id for b in (Backend.from_api(info) for info in listed)}


def logs(name, tail=DEFAULT_TAIL, grep=None, limit=DEFAULT_LIMIT, cursor=0):
    """The log's last tail lines, those that match grep (a regular expression),
    limit at a time."""
    pattern = None
    if grep:
        try:
            pattern = re.compile(grep)
        except re.error as exc:
            raise errors.ValidationError(f"grep={grep!r} is not a regular expression: {exc}") from None
    client = client_of_job(name)
    lines = _log_text(client, name, tail).splitlines()
    if pattern:
        lines = [line for line in lines if pattern.search(line)]
    end = cursor + limit
    answer = {"job": name, "lines": lines[cursor:end], "total": len(lines), "next_cursor": end if end < len(lines) else None}
    note = _earlier_runs(client, name)
    return {**answer, "note": note} if note else answer


def _earlier_runs(client, name):
    """What a log of the run a job is on says of the runs before it: its
    machine keeps that run's alone. "" for a job of one run."""
    obj = client.job_object(name)
    runs = _runs(client, obj)
    # Between runs (its machine lost, the next not started) the last is not the one the log is of.
    if len(runs) < 2 or len(runs) == len((obj.get("status") or {}).get("attempts") or []):
        return ""
    before = "; ".join(f"run {i} on {run['machine']}: {run['how']}" for i, run in enumerate(runs[:-1], 1))
    return f"this is run {len(runs)} of {name}, on {runs[-1]['machine']}; before it, {before}"


def cancel(name, session=""):
    """Stop a job. A session stops only what it started."""
    client = client_of_job(name)
    if session:
        labels = (client.job_object(name).get("metadata") or {}).get("labels") or {}
        if labels.get(agents.SESSION) != session:
            raise errors.ValidationError(f"{name} was started by another session or by a person: this one does not stop it")
    client.cancel(name)
    return {"job": name, "cancelled": True}


def delete(name):
    """Delete a job: its record and its log. What it wrote to the person's
    bucket stays until `zenthros clean --results`."""
    client_of_job(name).delete(name)
    return {"job": name, "deleted": True}


def debug(name, log_lines=DEBUG_LOG_LINES):
    """What someone looking into a job needs, in one dictionary: the job as
    the hub keeps it, with what it waits for and where a failure came from
    (its env's values hidden, its inline code as its SHA-256), its latest
    reports and its cost, the end of its log, its machine as targets shows
    it, the versions, and the hub and Workspace. The session's key and
    token, and the job's env values, are hidden wherever they are, and so
    is each string shaped like a key, a token, a password or a signature
    (redact); hidden says how many. A part that cannot be read says why in
    its place, and the others are there."""
    client = client_of_job(name)
    hub = client.transport == "zenthros-api"
    answer = {"job": name, "made": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}
    if hub:
        answer.update(server=client.server, workspace=client.workspace)
    obj = _gathered(lambda: client.job_object(name))
    answer["object"], values = _without_values(obj)
    hidden = len(values)
    session = [os.environ.get(config.API_KEY_ENV, ""), client.credential() if hub else ""]
    exact = [*session, *values]
    answer["reports"] = _gathered(lambda: [_report(view) for view in client.latest_reports(name)])
    answer["cost"] = _gathered(lambda: client.job_cost(name))
    backend = ((obj.get("status") or {}).get("lease") or {}).get("backendID") if "error" not in obj else ""
    if backend:
        answer["machine"] = _gathered(lambda: _machine(client, backend) if hub else {"id": backend})
    log = _gathered(lambda: redact.text(_log_text(client, name, log_lines), exact))
    if isinstance(log, dict):
        answer["log"] = log
    else:
        answer["log"] = [line[:DEBUG_LINE_CHARS] for line in log[0].splitlines()[-log_lines:]]
        hidden += log[1]
    answer["versions"] = {"sdk": sdk_version(), "wire": WIRE, "hub": client.hub_release if hub else "",
                          "python": platform.python_version(), "platform": platform.platform()}
    answer, found = redact.tree(answer, exact)
    answer["hidden"] = hidden + found
    # The session's own key never leaves, whatever else went wrong.
    redact.refuse_if_left(json.dumps(answer), session)
    return answer


def debug_json(answer, limit=DEBUG_MAX_BYTES):
    """debug's answer as compact JSON of at most limit bytes: what does not
    fit goes, the log's first lines first, then the reports."""
    while True:
        written = json.dumps(answer, separators=(",", ":"), ensure_ascii=False)
        log = answer.get("log")
        if len(written.encode()) <= limit:
            return written
        if isinstance(log, list) and log:
            kept = log[max(1, len(log) // 2):]
            answer = {**answer, "log": kept, "log_lines_left_out": answer.get("log_lines_left_out", 0) + len(log) - len(kept)}
        elif "reports" in answer:
            answer = {key: value for key, value in answer.items() if key != "reports"}
            answer["reports_left_out"] = True
        else:
            return written


def _gathered(read):
    """read(), or {"error": why} when it raises: one part of what debug
    gathers that cannot be read must not keep the others from someone
    looking into a failure."""
    try:
        return read()
    except Exception as exc:  # whatever it was is what they need to see
        return {"error": f"{type(exc).__name__}: {exc}"}


def _without_values(obj):
    """(obj with no managedFields, each env entry's value as <hidden> and
    its name kept, and an inline text as its SHA-256 and size, the values
    it hid). An env list or an inline text anywhere counts: a Manifest's
    own objects have them too."""
    if not isinstance(obj, dict):
        return obj, []
    meta = {key: value for key, value in (obj.get("metadata") or {}).items() if key != "managedFields"}
    values = []

    def hide(entry):
        if isinstance(entry, dict) and isinstance(entry.get("value"), str) and entry["value"]:
            values.append(entry["value"])
            return {**entry, "value": redact.HIDDEN}
        return walk(entry)

    def walk(value):
        if isinstance(value, list):
            return [walk(item) for item in value]
        if not isinstance(value, dict):
            return value
        out = {}
        for key, item in value.items():
            if key == "env" and isinstance(item, list):
                out[key] = [hide(entry) for entry in item]
            elif key == "inline" and isinstance(item, str):
                out[key] = {"sha256": hashlib.sha256(item.encode()).hexdigest(), "size": len(item)}
            else:
                out[key] = walk(item)
        return out

    return walk({**obj, "metadata": meta} if "metadata" in obj else obj), values


def _report(view):
    """One report as debug gives it, without a result's own bytes."""
    payload = dict(view.payload)
    result = payload.get(RESULT_REPORT)
    if isinstance(result, dict) and carried.BYTES_KEY in result:
        payload[RESULT_REPORT] = {**result, carried.BYTES_KEY: "<the result, left out>"}
    return {"producer": view.producer_id, "sequence": view.sequence, "arrival": view.arrival, "final": view.final,
            "produced_at": view.produced_at, "payload": payload, "artifacts": view.artifacts}


def _machine(client, backend):
    """The job's machine's row in targets, or its ID alone where targets
    does not show it (gone, or out of the caller's sight)."""
    row = next((row for row in client.targets().get("targets") or () if row.get("id") == backend), None)
    return row or {"id": backend}


def exit_code_of(answer):
    """The exit code a command line gives for a job that ended: its process's;
    130 cancelled; 1 failed with none; 0 succeeded."""
    state = answer.get("state")
    if answer.get("exit_code") is not None:
        return answer["exit_code"]
    if state == _state(CANCELLED):
        return 130
    return 0 if state == _state(SUCCEEDED) else 1 if state == _state(FAILED) else 125
