# SPDX-License-Identifier: Apache-2.0

"""`zenthros mcp`: Zenthros for an agent, over MCP on stdin and stdout (one JSON
message per line). Its tools are zenthros.tools'.

    claude mcp add zenthros -- zenthros mcp

Each server process is a session: what it starts carries its label, and only it
stops that (a session of its own name: ZENTHROS_AGENT_SESSION).
"""

import contextlib
import json
import os
import sys
import uuid

from zenthros import errors, tools
from zenthros.jobs.wire import sdk_version

PROTOCOL = "2025-11-25"
KNOWN = {"2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"}
SESSION_ENV = "ZENTHROS_AGENT_SESSION"
# The log's lines debug gives an agent: few, to spend little of its context;
# logs reads more.
DEBUG_LOG_LINES = 50
# The jobs one answer of jobs gives an agent.
JOBS_LIMIT = 20

_JOB = {"job": {"type": "string", "description": "The job's name, as run returned it."}}
TOOLS = [
    {"name": "targets",
     "description": "Where code can run: each place's type, status, CPUs, memory and GPUs, its price per hour, whether you "
                    "may use it, and when you may not, the command your user runs to allow it (to_allow).",
     "inputSchema": {"type": "object", "properties": {}}, "annotations": {"readOnlyHint": True}},
    {"name": "offers",
     "description": "What the Workspace's templates make machines of: each instance type in each region and zone a template "
                    "places it in, with its CPUs, memory, GPUs and price per hour, cheapest first. Only what a template "
                    "of the Workspace can make. Filters are the least one machine has, as run takes them. live=true "
                    "asks the providers now, in up to half a minute: what is left to rent where one says it (Vast.ai, "
                    "RunPod), each host's network and disk in a market (Vast.ai), and the others' prices, read again.",
     "inputSchema": {"type": "object", "properties": {
         "template": {"type": "string", "description": "Only this template's offers."},
         "region": {"type": "string", "description": 'Only there: a region ("us-east-2"), or a country\'s code ("CA").'},
         "cpu": {"type": "string", "description": 'CPUs: "8".'},
         "memory": {"type": "string", "description": 'Memory: "32Gi", or a number of GiB.'},
         "gpu": {"description": 'A GPU model, such as "A10G", or how many GPUs, such as 2.', "oneOf": [{"type": "string"}, {"type": "integer"}]},
         "max_usd_h": {"type": "number", "description": "The most an hour, in USD."},
         "spot": {"type": "boolean", "description": "true: only Spot; false: only on-demand."},
         "limit": {"type": "integer", "description": "Rows; default 20, at most 200. more says how many were left out."},
         "live": {"type": "boolean", "description": "true: what is for rent now. The next ones need it."},
         "min_down_mbps": {"type": "number", "description": "The least download speed, in Mbps."},
         "min_up_mbps": {"type": "number", "description": "The least upload speed, in Mbps."},
         "download_gb": {"type": "number", "description": "What the machine will download: each host says the minutes and the "
                                                          "cost, cheapest session first."},
         "upload_gb": {"type": "number", "description": "What it will upload."},
         "hours": {"type": "number", "description": "How long the session is; default 1."}}},
     "annotations": {"readOnlyHint": True}},
    {"name": "spend",
     "description": "What the Workspace's machines spent today (USD, since 00:00 UTC) and cost per hour now, and each cap "
                    "of the administrator over them: what it allows, what is used of it, and what it leaves a new machine "
                    "(for a budget, the most it may cost per hour).",
     "inputSchema": {"type": "object", "properties": {}}, "annotations": {"readOnlyHint": True}},
    {"name": "run",
     "description": "Start a command somewhere and return at once, with its job name. By default it runs on a snapshot of "
                    "the git worktree as it is now, uncommitted changes included: later edits do not touch it. Never waits; "
                    "ask status later, not often. A session that cannot wait gives its user the job's name: the job goes on "
                    "without it, and status and logs answer later, from any session. On a target that costs money it needs "
                    "your user's word first (targets says how), and it ends after 2 h unless timeout says otherwise.",
     "inputSchema": {"type": "object", "required": ["command"], "properties": {
         "command": {"description": "A list of words, or a string for sh -c.",
                     "oneOf": [{"type": "array", "items": {"type": "string"}}, {"type": "string"}]},
         "on": {"type": "string", "description": "A name from targets; none: this computer."},
         "snapshot": {"type": "boolean", "description": "Default true."},
         "timeout": {"type": "string", "description": 'It ends the job: "30m", "2h". Default 2h.'},
         "keep": {"type": "boolean", "description": "Keep the machine for the next run, instead of a new one."},
         "fresh": {"type": "boolean", "description": "A new machine no job ran on, not one with nothing to do: for a final test."},
         "dry_run": {"type": "boolean", "description": "Say what would happen; nothing is created."},
         "name": {"type": "string"},
         "code_dir": {"type": "string", "description": "The repository. Default: the current directory."},
         "image": {"type": "string"}, "env": {"type": "string", "description": "An environment: the ones each target has, in targets."}, "cpu": {"type": "string"}, "memory": {"type": "string"},
         "gpu": {"type": "integer"}}}},
    {"name": "status",
     "description": "A job: state; exit_code (the process's; none when a machine failed, see reason); reason and message; "
                    "waiting_for, what a job not started yet waits for (machine_starting, no_free_slot, workspace_limit, "
                    "spend_cap, no_candidate, upstream, or admission_queue while the hub has not sent it yet); cause, "
                    "where a failure came from (job, cloud, hub, unknown); took_s; machine and its runs; once it "
                    "ended, cost_usd and artifacts; threads_left when its function returned and left threads running.",
     "inputSchema": {"type": "object", "required": ["job"], "properties": _JOB}, "annotations": {"readOnlyHint": True}},
    {"name": "jobs",
     "description": "The jobs on this computer and in the Workspace, newest first: each one's state, exit_code, reason, "
                    "waiting_for, cause, machine, took_s and cost_usd. today: only today's (since 00:00 UTC), with what "
                    "they and the Workspace's machines spent.",
     "inputSchema": {"type": "object", "properties": {
         "limit": {"type": "integer", "description": f"Jobs per answer; default {JOBS_LIMIT}."},
         "cursor": {"type": "integer", "description": "next_cursor of the last answer."},
         "today": {"type": "boolean", "description": "Only today's jobs, and what the day spent."}}},
     "annotations": {"readOnlyHint": True}},
    {"name": "logs",
     "description": "Only the lines asked for of a job's log: grep= first, to read little. note says when the log is of a "
                    "later run than the first, and how the earlier ones ended.",
     "inputSchema": {"type": "object", "required": ["job"], "properties": {
         **_JOB, "tail": {"type": "integer", "description": "Look at its last lines; default 2000."},
         "grep": {"type": "string", "description": "A regular expression."},
         "limit": {"type": "integer", "description": "Lines per answer; default 100."},
         "cursor": {"type": "integer", "description": "next_cursor of the last answer."}}},
     "annotations": {"readOnlyHint": True}},
    {"name": "debug",
     "description": "What someone looking into a job needs, with the session's key, the job's env values and what "
                    "looks like a key, a token or a password hidden: the job as the hub keeps it (what it waits "
                    "for, where a failure came from), its latest reports and cost, its machine, the last 50 lines of its "
                    "log, and the versions. For your user to read, then send to the hub's administrator: `zenthros debug "
                    "JOB` writes it to a file with 200 lines of the log.",
     "inputSchema": {"type": "object", "required": ["job"], "properties": _JOB}, "annotations": {"readOnlyHint": True}},
    {"name": "cancel", "description": "Stop a job this session started. One another session or a person started is refused.",
     "inputSchema": {"type": "object", "required": ["job"], "properties": _JOB}, "annotations": {"destructiveHint": True}},
]
_NAMES = {tool["name"] for tool in TOOLS}


def _call(name, arguments, session):
    args = dict(arguments)
    if name == "targets":
        return tools.targets()
    if name == "spend":
        return tools.spend()
    if name == "offers":
        return tools.offers(**args)
    if name == "jobs":
        return tools.jobs(**{"limit": JOBS_LIMIT, **args})
    if name == "run":
        return tools.run(args.pop("command"), session=session, **args)
    job = args.pop("job")
    if name == "status":
        return tools.status(job)
    if name == "logs":
        return tools.logs(job, **args)
    if name == "debug":
        return tools.debug(job, log_lines=DEBUG_LOG_LINES)
    return tools.cancel(job, session=session)


def _answer(message, session):
    method, params = message.get("method"), message.get("params") or {}
    if method == "initialize":
        asked = params.get("protocolVersion")
        return {"protocolVersion": asked if asked in KNOWN else PROTOCOL, "capabilities": {"tools": {}},
                "serverInfo": {"name": "zenthros", "version": sdk_version()}}
    if method == "ping":
        return {}
    if method == "tools/list":
        return {"tools": TOOLS}
    if method == "tools/call":
        name = params.get("name")
        if name not in _NAMES:
            raise LookupError(f"no tool {name!r}")
        try:
            # What the SDK prints must not reach the protocol's stream.
            with contextlib.redirect_stdout(sys.stderr):
                result = _call(name, params.get("arguments") or {}, session)
        except (errors.ZenthrosError, ValueError, LookupError, PermissionError, RuntimeError, OSError, TypeError) as exc:
            return {"content": [{"type": "text", "text": str(exc) or type(exc).__name__}], "isError": True}
        return {"content": [{"type": "text", "text": json.dumps(result)}], "isError": False}
    raise NotImplementedError(str(method))


def _send(stdout, message):
    stdout.write(json.dumps(message) + "\n")
    stdout.flush()


def serve(stdin=None, stdout=None, session=None):
    """Answer until the client closes stdin."""
    stdin, stdout = stdin or sys.stdin, stdout or sys.stdout
    session = session or os.environ.get(SESSION_ENV) or uuid.uuid4().hex[:12]
    for line in stdin:
        if not line.strip():
            continue
        try:
            message = json.loads(line)
        except ValueError:
            _send(stdout, {"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "not JSON"}})
            continue
        if "id" not in message:
            continue
        reply = {"jsonrpc": "2.0", "id": message["id"]}
        try:
            reply["result"] = _answer(message, session)
        except NotImplementedError as exc:
            reply["error"] = {"code": -32601, "message": f"no method {exc}"}
        except LookupError as exc:
            reply["error"] = {"code": -32602, "message": str(exc)}
        _send(stdout, reply)
