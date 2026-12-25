# SPDX-License-Identifier: Apache-2.0

"""zenthros: the user's command line (usability R2).

    zenthros login                 log in (zenthros.login)
    zenthros attach my-vm          connect a machine (zenthros.attach)
    zenthros targets               where you can run (zenthros.targets)
    zenthros spend                 what your machines spend today, and the caps (zenthros.spend)
    zenthros account add vastai    rent in your own account with a provider (zenthros.add_account)
    zenthros install my-vm -r requirements.txt
                                   packages for every function there (zenthros.install)
    zenthros store s3://my-bucket/zenthros
                                   your bucket for calls and results (zenthros.set_store)
    zenthros detach my-vm          disconnect it (zenthros.delete)
    zenthros run --on my-vm -- make test
                                   run a command, here if no --on (zenthros.run)
    zenthros jobs | status | logs | cancel
                                   what ran and what runs (--json: for a script)
    zenthros mcp                   the same for an agent, over MCP
    zenthros agent allow gcp-lab   let your agents use what costs money
    zenthros agent skill           tell your agents how, in this project
    zenthros ui                    the same on a page, for this computer

Each command is its Python twin, called the same way, so a notebook does
the same with zenthros.<twin>(...). What goes wrong is one line, "✗ ...",
that ends with what to do; the exit code is 1.
"""

import argparse
import json
import os
import shlex
import sys

from zenthros import errors

_TTY = sys.stdout.isatty() and not os.environ.get("NO_COLOR")


def _bold(text):
    return f"\033[1m{text}\033[0m" if _TTY else text


def select(label, options, default=0, stdin=None, stdout=None):
    """The index of one of options. Arrows on a terminal; a number
    anywhere else (a notebook, a pipe). No question mark: a label."""
    stdin, stdout = stdin or sys.stdin, stdout or sys.stdout
    label = label.ljust(15)
    if stdin.isatty() and stdout.isatty():
        return _select_arrows(label, options, default)
    numbered = "  ".join(f"{i + 1}) {o}" for i, o in enumerate(options))
    while True:
        stdout.write(f"{label}› {numbered}  [{default + 1}]: ")
        stdout.flush()
        answer = stdin.readline()
        if not answer:
            raise errors.ValidationError(f"no answer for {label.strip()}: pass it as a flag (zenthros attach --help)")
        answer = answer.strip()
        if not answer:
            choice = default
        elif answer.isdigit() and 1 <= int(answer) <= len(options):
            choice = int(answer) - 1
        else:
            stdout.write(f"Type a number from 1 to {len(options)}.\n")
            continue
        stdout.write(f"{label}› {options[choice]}\n")
        return choice


def _select_arrows(label, options, index):
    import termios
    import tty

    def draw(final=False):
        if final:
            line = f"{label}› {_bold(options[index])}"
        else:
            parts = [(f"\033[7m {o} \033[0m" if i == index else f" {o} ") for i, o in enumerate(options)]
            line = f"{label}›" + " ".join(parts) + "   ←/→, Enter"
        sys.stdout.write("\r\033[2K" + line)
        sys.stdout.flush()

    fd = sys.stdin.fileno()
    saved = termios.tcgetattr(fd)
    try:
        tty.setcbreak(fd)
        draw()
        while True:
            ch = sys.stdin.read(1)
            if ch in ("\r", "\n"):
                break
            if ch == "\x03":
                raise KeyboardInterrupt
            if ch == "\x1b":
                seq = sys.stdin.read(2)
                if seq == "[C":
                    index = (index + 1) % len(options)
                elif seq == "[D":
                    index = (index - 1) % len(options)
            elif ch.isdigit() and 1 <= int(ch) <= len(options):
                index = int(ch) - 1
            draw()
    finally:
        termios.tcsetattr(fd, termios.TCSADRAIN, saved)
    draw(final=True)
    sys.stdout.write("\n")
    return index


def parser():
    p = argparse.ArgumentParser(prog="zenthros", description="Run your code on your machines.")
    p.add_argument("--version", action="store_true", help="this SDK's version, and the hub's")
    sub = p.add_subparsers(dest="cmd", metavar="<command>")

    login = sub.add_parser("login", help="log in")
    login.add_argument("--key", help="an API key the hub's administrator gave you (- reads it from stdin, "
                       "so it stays out of the shell's history)")
    login.add_argument("--server", metavar="URL", help="no key: sign in with Google on this hub, for a Workspace of your own")
    login.add_argument("--ca-file", metavar="FILE", help="the hub's CA, when its certificate is not a public one")
    login.add_argument("--google", action="store_true", help="sign in with Google again (your key ended)")
    sub.add_parser("logout", help="log out")

    a = sub.add_parser("attach", help="connect a machine")
    a.add_argument("name")
    a.add_argument("--type", dest="kind", metavar="vm|container|kubernetes|local")
    a.add_argument("--runtime", metavar="containerd|systemd", help="VM only: where its jobs run")
    a.add_argument("--print", dest="print_only", action="store_true", help="print the lines, do not wait")
    a.add_argument("--ssh", metavar="USER@HOST", help="run the lines over ssh")
    a.add_argument("--key", metavar="FILE", help="ssh key")
    a.add_argument("--no-test", dest="test", action="store_false", help="skip the test run")
    a.add_argument("--cpus", type=float, help="This computer only: its CPUs (an existing one changes size in place)")
    a.add_argument("--memory", metavar="SIZE", help="This computer only: its memory, as 6g or 6Gi")

    tg = sub.add_parser("targets", help="where you can run")
    tg.add_argument("--json", action="store_true")

    of = sub.add_parser("offers", help="what your templates' machines cost, cheapest first")
    of.add_argument("template", nargs="?", help="only this template's")
    of.add_argument("--region", metavar="REGION", help="only there: us-east-2, or a country's code, CA")
    of.add_argument("--cpu", help="at least this many CPUs")
    of.add_argument("--memory", metavar="SIZE", help="at least this much memory: 32Gi, or a number of GiB")
    of.add_argument("--gpu", help="a GPU model (A10G), or how many GPUs (2)")
    of.add_argument("--max-usd-h", type=float, metavar="USD", help="at most this much an hour")
    buy = of.add_mutually_exclusive_group()
    buy.add_argument("--spot", dest="spot", action="store_true", default=None, help="only Spot")
    buy.add_argument("--on-demand", dest="spot", action="store_false", help="only on-demand")
    of.add_argument("--limit", type=int, default=20, help="how many rows (at most 200)")
    of.add_argument("--live", action="store_true", help="what is for rent now, asked of the providers; a market's hosts (Vast.ai) with their network")
    of.add_argument("--min-down-mbps", type=float, metavar="MBPS", help="--live: at least this download speed")
    of.add_argument("--min-up-mbps", type=float, metavar="MBPS", help="--live: at least this upload speed")
    of.add_argument("--download-gb", type=float, metavar="GB", help="--live: what the machine downloads; cheapest session first")
    of.add_argument("--upload-gb", type=float, metavar="GB", help="--live: what it uploads")
    of.add_argument("--hours", type=float, help="--live: how long the session is (1)")
    of.add_argument("--json", action="store_true")

    sp = sub.add_parser("spend", help="what your machines spend today, and the caps over them")
    sp.add_argument("--json", action="store_true")

    ac = sub.add_parser("account", help="your own accounts with providers, where your machines are made and billed")
    ac.add_argument("action", nargs="?", choices=("add", "remove"), help="none: show them")
    ac.add_argument("provider", nargs="?", metavar="PROVIDER", help="aws, gcp, runpod, vastai: those your hub has")
    ac.add_argument("account_id", nargs="?", metavar="ACCOUNT", help="add: your AWS account's 12 digits or your GCP project's ID; "
                    "the others take a key")
    ac.add_argument("--key", help="add: - reads the key from stdin; without it, it is asked for and not shown")
    ac.add_argument("--json", action="store_true")

    i = sub.add_parser("install", help="packages every function on a machine sees")
    i.add_argument("name")
    i.add_argument("packages", nargs="*", metavar="PACKAGE")
    i.add_argument("-r", "--requirements", metavar="FILE", help="a requirements.txt")

    st = sub.add_parser("store", help="your bucket, where calls and results go")
    st.add_argument("uri", nargs="?", metavar="s3://BUCKET/PREFIX|gs://BUCKET/PREFIX", help="keep it with your login (no URI: show it)")
    st.add_argument("--forget", action="store_true", help="keep no bucket")
    st.add_argument("--hours", type=int, metavar="N", help="s3://: how long a machine's credentials for it last, "
                    "1 to 36 (default 12)")

    d = sub.add_parser("detach", help="disconnect a machine")
    d.add_argument("name")

    r = sub.add_parser("run", help="run a command (a .py file: with Python)")
    r.add_argument("--on", metavar="NAME", help="a name from zenthros targets; none: this computer")
    r.add_argument("--snapshot", action="store_true", help="the whole git worktree, as it is now")
    r.add_argument("--detach", action="store_true", help="do not wait: it goes on without this computer")
    r.add_argument("--dry-run", action="store_true", help="say what would happen; nothing is created")
    r.add_argument("--timeout", metavar="TIME", help='it ends the job: "30m", "2h"')
    r.add_argument("--name")
    r.add_argument("--keep", action="store_true", help="keep the machine made for it")
    r.add_argument("--fresh", action="store_true", help="a new machine no job ran on, not one with nothing to do")
    r.add_argument("--code-dir", default=".", metavar="DIR")
    r.add_argument("--image", default="")
    r.add_argument("--env", default="", metavar="NAME", help="an environment from zenthros env list")
    r.add_argument("--cpu")
    r.add_argument("--memory")
    r.add_argument("--gpu", type=int)
    r.add_argument("--json", action="store_true")
    r.add_argument("command", nargs=argparse.REMAINDER, metavar="-- COMMAND")
    # What run takes before the command: after it, with no --, the same words
    # would be the command's.
    r.set_defaults(run_flags=frozenset(flag for action in r._actions for flag in action.option_strings))

    j = sub.add_parser("jobs", help="what ran and what runs; with a name, that job")
    j.add_argument("name", nargs="?", help="one job, as status shows it")
    j.add_argument("--delete", action="store_true", help="delete that job (what it wrote to your bucket stays)")
    j.add_argument("--limit", type=int, default=50)
    j.add_argument("--today", action="store_true",
                   help="only today's (since 00:00 UTC, as spend counts), and what they and the machines spent")
    j.add_argument("--json", action="store_true")
    s = sub.add_parser("status", help="one job")
    s.add_argument("job")
    s.add_argument("--json", action="store_true")
    g = sub.add_parser("logs", help="a job's log")
    g.add_argument("job")
    g.add_argument("--tail", type=int, default=2000)
    g.add_argument("--grep", metavar="REGEX")
    g.add_argument("--limit", type=int, default=2000)
    g.add_argument("--json", action="store_true")
    c = sub.add_parser("cancel", help="stop a job")
    c.add_argument("job")
    c.add_argument("--json", action="store_true")
    d = sub.add_parser("debug", help="a file for whoever looks into a job, its keys hidden")
    d.add_argument("job")
    d.add_argument("-o", "--output", metavar="FILE", help="where to write it (zenthros-debug-JOB.json)")

    cl = sub.add_parser("clean", help="what you name; with nothing named, this project's local containers")
    cl.add_argument("--containers", action="store_true", help="this project's local containers that hold no live job")
    cl.add_argument("--results", action="store_true", help="what jobs no longer listed (past their keep_for) left, here and "
                                                         "in your bucket, but for their outputs; and what data/ holds for "
                                                         "30 days or more. A job still listed keeps all of it")
    cl.add_argument("--outputs", action="store_true", help="with --results, their outputs too")
    cl.add_argument("--envs", action="store_true", help="also the cached Python of images no container has")
    cl.add_argument("--images", action="store_true", help="also the images zenthros env build made here, the copies jobs here pulled "
                                                         "of what zenthros env push published, and the builder and its cache")
    cl.add_argument("--cache", action="store_true", help="also the cache entries older than --older")
    cl.add_argument("--older", default="180d", help="how old an entry must be to go (--cache): 180d, the default")
    cl.add_argument("--store", metavar="AGE", help="also what your bucket's jobs left, older than AGE; keeps what a "
                                                    "live job or a good cache entry needs")
    cl.add_argument("--dry-run", action="store_true", help="say what would go; nothing is removed")
    cl.add_argument("--json", action="store_true")
    _env_parser(sub)
    _cache_parser(sub)
    sub.add_parser("mcp", help="serve an agent over MCP, on stdin and stdout")
    ag = sub.add_parser("agent", help="what your agents may spend").add_subparsers(dest="agent_cmd", metavar="<command>", required=True)
    al = ag.add_parser("allow", help="let them use a target that costs money")
    al.add_argument("target")
    al.add_argument("--max-machines", type=int, help="at most this many at a time")
    de = ag.add_parser("deny", help="take that back")
    de.add_argument("target")
    sk = ag.add_parser("skill", help="the file that tells your agents how to use Zenthros")
    sk.add_argument("--to", default=".claude/skills", metavar="FOLDER", help="where agents look for skills; default: this project's")
    u = sub.add_parser("ui", help="what --json says, on a page, for this computer")
    u.add_argument("--port", type=int, default=0, help="default: any free one")
    u.add_argument("--no-open", dest="open", action="store_false", help="print the address, do not open a browser")
    return p


JOB_COLUMNS = ("NAME", "STATE", "MACHINE", "CREATED", "TOOK", "COST", "FUNCTION")


def _took_text(seconds):
    """1h 02m, 3m 05s, 42s; "" for a job that has not run."""
    if seconds is None:
        return ""
    hours, rest = divmod(int(seconds), 3600)
    minutes, secs = divmod(rest, 60)
    return f"{hours}h {minutes:02d}m" if hours else f"{minutes}m {secs:02d}s" if minutes else f"{secs}s"


def _usd(value):
    """$0.0123; "-" where nothing prices it (this computer, your own machine)."""
    return "-" if value is None else f"${value:.4f}"


def _ago(stamp, now):
    from zenthros.jobs.handle import seconds_at

    at = seconds_at(stamp)
    if at is None:
        return ""
    seconds = max(0, int(now - at))
    for unit, size in (("d", 86400), ("h", 3600), ("m", 60)):
        if seconds >= size:
            return f"{seconds // size}{unit} ago"
    return f"{seconds}s ago"


# What a job not sent to a machine yet waits for (tools.jobs' waiting_for,
# the hub's codes), in the STATE column. admission_queue is the hub's own
# turn, milliseconds: nothing to say.
WAIT_WORDS = {"upstream": "upstream", "machine_starting": "machine starting", "no_free_slot": "busy",
              "workspace_limit": "quota", "spend_cap": "budget", "no_candidate": "no fit"}


def state_text(row):
    """A job's STATE cell: its state, and in parentheses why: what it
    waits for; why it failed, and where from when it was not the job
    (cloud, hub, unknown); its exit code; or the threads its function left
    running after it returned."""
    from zenthros.jobs.handle import PROCESS_FAILED

    exited = f"exit {row['exit_code']}" if row["exit_code"] not in (None, 0) else ""
    if row["state"] == "failed":
        reason = row["reason"]
        why = [exited if exited and reason in ("", PROCESS_FAILED) else reason or exited]
        if row.get("cause") not in (None, "", "job"):
            why.append(row["cause"])
    elif exited:
        why = [exited]
    elif row.get("threads_left"):
        why = [f"function returned, {row['threads_left']}"]
    else:
        why = [WAIT_WORDS.get(row.get("waiting_for"), "")]
    why = ", ".join(part for part in why if part)
    return f"{row['state']} ({why})" if why else row["state"]


def jobs_table(rows, now=None):
    """zenthros jobs for a person (tools.jobs' rows): a column each, newest
    first, a map spread over machines on a line of its own with its jobs
    under it. "" for no rows."""
    import time

    now = time.time() if now is None else now

    def function(row, tasks):
        return f"{row['function']} ×{tasks}" if tasks > 1 else row["function"]

    def line(row, indent=""):
        return (indent + row["job"], state_text(row), row["machine"], _ago(row["created"], now), _took_text(row["took_s"]),
                _usd(row["cost_usd"]), function(row, row["tasks"]))

    lines, shown = [], set()
    for row in rows:
        group = row.get("map")
        if not group:
            lines.append(line(row))
        elif group not in shown:
            shown.add(group)
            parts = [part for part in rows if part.get("map") == group]
            # A job of several tasks has no machine of its own: its tasks do.
            machines = len({part["machine"] for part in parts if part["machine"]})
            priced = [part["cost_usd"] for part in parts if part["cost_usd"] is not None]
            lines.append((group, "", f"{machines} machine{'s' if machines > 1 else ''}" if machines else "", _ago(row["created"], now), "",
                          _usd(sum(priced)) if priced else "", function(row, row["map_size"])))
            lines += [line(part, "  ") for part in parts]
    if not lines:
        return ""
    widths = [max(len(cell) for cell in column) for column in zip(JOB_COLUMNS, *lines)]
    return "\n".join("  ".join(cell.ljust(width) for cell, width in zip(each, widths)).rstrip()
                     for each in (JOB_COLUMNS, *lines))


def day_line(today):
    """What today's jobs cost beside what the Workspace's machines spent:
    the rest is machines starting, waiting for a job, or running one made
    before midnight. "" without the day."""
    if not today:
        return ""
    since = f"since {today['since'][:10]} 00:00 UTC"
    unpriced = f" ({today['unpriced']} with no price)" if today["unpriced"] else ""
    rest = today["machines_usd"] - today["jobs_usd"]
    line = f"\ntoday ({since}): jobs {_usd(today['jobs_usd'])}{unpriced}, machines {_usd(today['machines_usd'])}"
    if rest > 0:
        line += f"; the other {_usd(rest)} is machines starting, waiting for a job, or running one made before"
    return line


def status_text(answer):
    """zenthros status for a person: a line a field, and each run on a line
    of its own when the job ran more than once."""
    lines = [f"{key}: {value}" for key, value in answer.items() if key != "runs" and value not in (None, "", [])]
    runs = answer.get("runs") or []
    if len(runs) > 1:
        lines.append("runs:")
        lines += [f"  {i}. {run['machine']}, {_clock(run['started'])}–{_clock(run['ended']) or 'now'}: {run['how']}"
                  for i, run in enumerate(runs, 1)]
    return "\n".join(lines)


def _clock(stamp):
    """22:19:08 of 2026-11-21T22:19:08Z, the time of day in UTC."""
    return str(stamp or "")[11:19]


def _show(args, answer, text, out):
    import json

    print(json.dumps(answer) if args.json else text, file=out)


def _debug(args, out):
    """Write tools.debug's answer to a file, and say what is in it."""
    from zenthros import tools

    answer = tools.debug(args.job)
    written = tools.debug_json(answer)
    path = args.output or f"zenthros-debug-{args.job}.json"
    with open(path, "w", encoding="utf-8") as handle:
        handle.write(written)
    log = json.loads(written)["log"]
    parts = ["the job", *(["where the hub sent it and why"] if answer.get("server") else []),
             *(["its machine"] if "machine" in answer else []),
             f"the last {len(log)} log lines" if isinstance(log, list) else "why its log could not be read", "versions"]
    who = "your hub's administrator" if answer.get("server") else "whoever helps you with it"
    print(f"✓ {path} ({max(1, round(len(written.encode()) / 1024))} KB): {', '.join(parts)}.\n"
          f"  {_values(answer['hidden'])} hidden: keys, tokens, passwords and the job's env values. "
          f"Read it before you send it to {who}.", file=out)


def _values(count):
    return "1 value" if count == 1 else f"{count} values"


def _run(args, out):
    """The exit code: the process's; 125 if Zenthros could not start it."""
    from zenthros import tools

    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    if not command:
        print("✗ run what? zenthros run --on NAME -- COMMAND", file=out)
        return 2
    if args.command[:1] != ["--"]:
        at = next((i for i, word in enumerate(command) if word.split("=")[0] in args.run_flags), None)
        if at is not None:
            print(f"✗ {command[at].split('=')[0]} comes after the command, so it would be the command's: "
                  f"zenthros run {shlex.join(command[at:])} -- {shlex.join(command[:at])}", file=out)
            return 2
    if command[0].endswith(".py"):
        from zenthros.remote.options import settings

        command = [settings().python, *command]
    try:
        call, answer = tools.started(command, on=args.on, snapshot=args.snapshot, timeout=args.timeout, keep=args.keep,
                                     fresh=args.fresh, dry_run=args.dry_run, name=args.name, code_dir=args.code_dir,
                                     image=args.image, cpu=args.cpu, memory=args.memory, gpu=args.gpu, env=args.env)
    except (ValueError, LookupError, PermissionError, RuntimeError, TimeoutError, ConnectionError) as exc:
        print(f"✗ {str(exc).strip() or type(exc).__name__}", file=out)
        return 125
    if args.dry_run or args.detach:
        text = str(answer) if args.dry_run else f"{answer['job']} · on {answer['on']}: zenthros status {answer['job']}"
        _show(args, answer, text, out)
        return 0
    try:
        # The call it started: a job that ended before this waits still
        # prints its log here, which nobody has printed yet.
        call.result()
    except (errors.JobFailed, errors.JobCancelled):
        # Its end, which the status below gives as a code.
        pass
    except errors.ZenthrosError as exc:
        print(f"✗ {answer['job']}: {str(exc).strip() or type(exc).__name__}", file=out)
    ended = tools.status(answer["job"])
    if args.json:
        _show(args, ended, "", out)
    return tools.exit_code_of(ended)


def _env_parser(sub):
    commands = sub.add_parser("env", help="environments: your packages in an image, kept and published").add_subparsers(
        dest="env_cmd", metavar="<command>", required=True)
    n = commands.add_parser("new", help="an environment from an image")
    n.add_argument("name")
    n.add_argument("--from", dest="base", required=True, metavar="IMAGE")
    n.add_argument("--registry", default="", metavar="REGISTRY", help="where zenthros env push sends it")
    a = commands.add_parser("add", help="packages for the next build")
    a.add_argument("name")
    a.add_argument("packages", nargs="*")
    a.add_argument("-r", dest="requirements", metavar="FILE")
    a.add_argument("--upgrade", action="store_true", help="let the versions in the lock move")
    b = commands.add_parser("build", help="build it here; nothing happens if nothing changed")
    b.add_argument("name")
    b.add_argument("--force", action="store_true", help="build it anyway, and take what comes out as the environment")
    u = commands.add_parser("use", help="local calls run in it, and work with no network")
    u.add_argument("name", nargs="?")
    u.add_argument("--off", action="store_true", help="back to the default image")
    p = commands.add_parser("push", help="publish what you tried")
    p.add_argument("name")
    p.add_argument("dest", nargs="?", metavar="REGISTRY/NAME")
    p.add_argument("--zstd", action="store_true", help="compress it with zstd; check the destination reads it")
    p.add_argument("--platform", metavar="OS/ARCH", help="another architecture: built for it, other bytes, same versions")
    commands.add_parser("list", help="this project's environments")
    for command in (n, a, b, u, p, commands.choices["list"]):
        command.add_argument("--json", action="store_true")


def _run_env(args, out):
    from zenthros import env

    if args.env_cmd == "list":
        rows = env.to_rows(env.list())
        lines = [f"{'*' if row['in_use'] else ' '} {row['name']}  {row['base']}  {row['packages']} packages  "
                 f"python {row['python'] or '?'}  {row['content'][:19] or 'not built'}"
                 + (f"  → {row['published'][-1]}" if row["published"] else "") for row in rows]
        _show(args, {"environments": rows}, "\n".join(lines) or "no environments: zenthros env new NAME --from IMAGE", out)
    elif args.env_cmd == "new":
        found = env.new(args.name, args.base, registry=args.registry)
        _show(args, found.to_dict(), f"✓ {found.name}: {found.base}@{found.base_digest[:19]}…", out)
    elif args.env_cmd == "add":
        found = env.add(args.name, *args.packages, requirements=args.requirements, upgrade=args.upgrade)
        _show(args, found.to_dict(), f"✓ {found.name}: {', '.join(found.packages)}; zenthros env build {found.name}", out)
    elif args.env_cmd == "build":
        found = env.build(args.name, force=args.force)
        _show(args, found.to_dict(), f"✓ {found.name}: python {found.python or '?'} · {found.content}", out)
    elif args.env_cmd == "use":
        if args.off == bool(args.name):
            raise ValueError("zenthros env use NAME, or zenthros env use --off")
        found = env.use(None if args.off else args.name)
        text = f"✓ local calls run in {found.name}, and it works with no network" if found else "✓ the default image again"
        _show(args, found.to_dict() if found else {}, text, out)
    elif args.env_cmd == "push":
        entry = env.push(args.name, dest=args.dest, zstd=args.zstd, platform=args.platform,
                         out=sys.stderr if args.json else out)
        if args.json:
            _show(args, entry, "", out)


def _account(args, out):
    from zenthros import accountlist

    if args.action is None:
        found = accountlist.accounts()
        _show(args, found.to_dict(), str(found), out)
        return
    if not args.provider:
        raise errors.ValidationError(f"zenthros account {args.action} PROVIDER; zenthros account lists them")
    if args.action == "remove":
        accountlist.remove_account(args.provider)
        _show(args, {"provider": args.provider, "removed": True},
              f"✓ {args.provider}: account removed from the hub. What you made there for it, a key or the role of its setup, is yours to "
              f"end in {args.provider}'s console.", out)
        return
    if args.key not in (None, "-"):
        # In the command it would stay in the shell's history.
        raise errors.ValidationError("--key takes only -, which reads the key from stdin; without it, it is asked for and not shown")
    found = accountlist.add_account(args.provider, sys.stdin.readline() if args.key else None, account_id=args.account_id)
    if found.status == "needs setup" and not found.setup:
        raise errors.ValidationError(f"the hub gives no setup for the {args.provider} account {found.account_id}: {found.reason}. "
                                     "Its administrator can say why")
    if found.status == "needs setup" and not args.json:
        print(f"Run this in {args.provider}'s own shell, signed in to account {found.account_id} (it makes the identity your hub takes "
              f"on there and a network for the machines, nothing else):\n\n{found.setup}\n\nWaiting for it. Ctrl-C leaves the account "
              f"as it is: zenthros account add {args.provider} {found.account_id} goes on from here.", file=out, flush=True)
        found = accountlist.wait_setup(found)
        if not found.ready:
            raise errors.WaitTimeout(f"the {args.provider} account {found.account_id} is not set up yet: {found.reason}. Once the command "
                                     f"ran: zenthros account add {args.provider} {found.account_id}")
    if found.status == "not ready":
        raise errors.ValidationError(f"the {args.provider} account was kept but does not work: {found.reason}")
    text = f"✓ {args.provider}: account {found.account_id}"
    text += (f". The {args.provider} machines this Workspace creates are made and billed there" if found.ready else
             " kept; the hub is still checking it: zenthros account says when it is ready")
    _show(args, found.to_dict(), text, out)


def _version(out):
    """This SDK's version and wire, and with a hub set, what the hub runs."""
    from importlib import metadata

    from zenthros import config, signin
    from zenthros.jobs.wire import WIRE

    print(f"zenthros {metadata.version('zenthros')} (wire {WIRE})", file=out)
    found = config.load_context()
    server = (os.environ.get(config.SERVER_ENV, "") or found.get("server", "")).rstrip("/")
    if not server:
        return
    try:
        said = signin.hub_version(server, found.get("ca-data", ""))
    except errors.ZenthrosError as err:
        # 426 says what to install; no answer says so.
        print(f"hub {server}: {err}", file=out)
        return
    print(f"hub {server}: {said['release']} (wire {said['wire']})", file=out)


def run(args, out):
    import zenthros

    if args.version:
        _version(out)
    elif args.cmd == "login":
        if args.key:
            ws = zenthros.login(key=sys.stdin.readline().strip() if args.key == "-" else args.key)
        elif args.server or args.google:
            ws = zenthros.login(server=args.server or "", ca_file=args.ca_file or "", google=True)
        else:
            ws = zenthros.login()
        print(f"✓ Logged in (workspace: {getattr(ws, 'name', ws)})", file=out)
    elif args.cmd == "logout":
        zenthros.logout()
        print("✓ Logged out", file=out)
    elif args.cmd == "attach":
        zenthros.attach(args.name, type=args.kind, runtime=args.runtime, host=args.ssh, key=args.key,
                        wait=not args.print_only, test=args.test, out=out, cpus=args.cpus, memory=args.memory)
        if args.print_only:
            print("Then check with: zenthros targets", file=out)
    elif args.cmd == "targets":
        if args.json:
            from zenthros import tools

            _show(args, tools.targets(), "", out)
        else:
            from zenthros import machines

            machines.sweep(out=sys.stderr)
            print(zenthros.targets(), file=out)
    elif args.cmd == "offers":
        from zenthros.offerlist import offers

        found = offers(args.template, region=args.region, cpu=args.cpu, memory=args.memory, gpu=args.gpu, max_usd_h=args.max_usd_h, spot=args.spot,
                       limit=args.limit, live=args.live, min_down_mbps=args.min_down_mbps, min_up_mbps=args.min_up_mbps,
                       download_gb=args.download_gb, upload_gb=args.upload_gb, hours=args.hours)
        _show(args, found.to_dict(), str(found), out)
    elif args.cmd == "spend":
        from zenthros import spending

        found = spending.spend()
        _show(args, found.to_dict(), str(found), out)
    elif args.cmd == "account":
        _account(args, out)
    elif args.cmd == "install":
        zenthros.install(args.name, requirements=args.requirements, packages=args.packages, out=out)
    elif args.cmd == "store":
        from zenthros import userstore

        if args.hours is not None and not args.uri:
            raise errors.ValidationError("--hours goes with the bucket: zenthros store s3://BUCKET/PREFIX --hours N")
        if args.forget:
            userstore.set_store(None, out=out)
        elif args.uri:
            userstore.set_store(args.uri, out=out, hours=args.hours)
        else:
            kept, region = userstore.saved()
            shown = f"{kept} ({region}, machines' credentials {userstore.kept_hours()} h)" if region else kept
            print(shown or "no bucket kept: zenthros store s3://your-bucket/zenthros (or gs://)", file=out)
    elif args.cmd == "detach":
        rows = zenthros.targets()
        try:
            zenthros.delete(args.name)
        except LookupError:
            raise errors.ValidationError(f"no machine named {args.name}: see zenthros targets") from None
        print(f"✓ {args.name} detached", file=out)
        # No target has it: a join no machine used yet, so nothing runs there.
        kind = rows[args.name].type if args.name in rows else None
        if args.name in rows and rows[args.name].kind == "Local":
            print("Its container on this computer is removed, with the environments in it.", file=out)
        elif kind in ("vm", "container") and rows[args.name].state == "Offline":
            # Refused when it comes back: it stops then.
            print("It is offline: its agent stops its jobs and exits when it comes back, on its own. "
                  "The machine itself is yours and keeps running.", file=out)
        elif kind in ("vm", "container"):
            print("Its agent stops its jobs and exits on its own: there is nothing to stop first. "
                  "The machine itself is yours and keeps running.", file=out)
        elif kind == "k8s" and rows[args.name].detail.get("id"):
            release = f"zenthros-{rows[args.name].detail['id']}"
            print(f"Its agent stops. To take it off the cluster: helm uninstall {release} -n {release}", file=out)
    elif args.cmd == "run":
        args.exit = _run(args, out)
    elif args.cmd == "jobs" and args.delete:
        from zenthros import tools

        if not args.name:
            raise errors.ValidationError("zenthros jobs --delete takes the job's name: zenthros jobs NAME --delete")
        answer = tools.delete(args.name)
        _show(args, answer, f"✓ {args.name} deleted; what it wrote to your bucket stays until zenthros clean --results", out)
    elif args.cmd == "jobs" and args.name:
        from zenthros import tools

        answer = tools.status(args.name)
        _show(args, answer, status_text(answer), out)
    elif args.cmd == "jobs":
        from zenthros import tools

        answer = tools.jobs(limit=args.limit, today=args.today)
        _show(args, answer, "\n".join(filter(None, (jobs_table(answer["jobs"]) or "no jobs", day_line(answer.get("today"))))),
              out)
        if not args.json:
            # A place that did not answer: its jobs are not in the list.
            for place in answer.get("unreachable") or ():
                print(f"✗ {place}", file=sys.stderr)
    elif args.cmd == "status":
        from zenthros import tools

        answer = tools.status(args.job)
        _show(args, answer, status_text(answer), out)
    elif args.cmd == "logs":
        from zenthros import tools

        answer = tools.logs(args.job, tail=args.tail, grep=args.grep, limit=args.limit)
        note = [f"[zenthros: {answer['note']}]"] if answer.get("note") else []
        _show(args, answer, "\n".join(note + answer["lines"]), out)
    elif args.cmd == "cancel":
        from zenthros import tools

        answer = tools.cancel(args.job)
        _show(args, answer, f"✓ {args.job} cancelled", out)
    elif args.cmd == "debug":
        _debug(args, out)
    elif args.cmd == "clean":
        _clean(args, out)
    elif args.cmd == "env":
        _run_env(args, out)
    elif args.cmd == "cache":
        _run_cache(args, out)
    elif args.cmd == "ui":
        _ui(args, out)
    elif args.cmd == "mcp":
        from zenthros import mcp

        mcp.serve()
    elif args.cmd == "agent":
        from zenthros import agents

        if args.agent_cmd == "allow":
            agents.allow(args.target, max_machines=args.max_machines, out=out)
        elif args.agent_cmd == "skill":
            _skill(args, out)
        else:
            agents.deny(args.target, out=out)
    else:
        return False
    return True


def _cache_parser(sub):
    ca = sub.add_parser("cache", help="what ran and need not run again").add_subparsers(dest="cache_cmd", metavar="COMMAND",
                                                                                        required=True)
    li = ca.add_parser("ls", help="every entry, and whether it is good")
    li.add_argument("--json", action="store_true")
    sh = ca.add_parser("show", help="one entry: what makes it, and what it holds")
    sh.add_argument("key", help="the start of its key")
    sh.add_argument("--json", action="store_true")
    rm = ca.add_parser("rm", help="forget one entry; its bytes stay until a clean")
    rm.add_argument("key", help="the start of its key")
    rm.add_argument("--json", action="store_true")
    sy = ca.add_parser("sync", help="enter the jobs you sent with cache= and did not read since they ended")
    sy.add_argument("--json", action="store_true")
    ke = ca.add_parser("key", help="the key that signs your entries, to share them with another computer of yours")
    ke.add_argument("what", choices=["export", "import"])
    ke.add_argument("--json", action="store_true")


def _run_cache(args, out):
    from zenthros import cache

    if args.cache_cmd == "ls":
        rows = cache.ls()
        lines = [f"{row['key'][:12]}  {row['fn'] or '?':<20} {row['job'] or '?':<28} {row['at'] or '?'}" if row["valid"] else
                 f"{row['key'][:12]}  not good: {row['problem']}" for row in rows]
        _show(args, {"entries": rows}, "\n".join(lines) or "nothing in the cache", out)
    elif args.cache_cmd == "show":
        answer = cache.show(args.key)
        _show(args, answer, json.dumps(answer, indent=1), out)
    elif args.cache_cmd == "rm":
        removed = cache.rm(args.key)
        _show(args, {"removed": removed}, f"✓ forgot {', '.join(key[:12] for key in removed)}", out)
    elif args.cache_cmd == "sync":
        entered = cache.sync()
        _show(args, {"entered": entered}, f"✓ entered {', '.join(entered)}" if entered else "nothing new", out)
    elif args.what == "export":
        print(cache.export_key(), file=out)
    else:
        cache.import_key(sys.stdin.read())
        print("✓ this computer now signs and reads the entries of that key", file=out)


def _ui(args, out):
    from zenthros import ui

    server = ui.serve(args.port)
    print(f"zenthros ui · {server.url} · this computer only; Ctrl-C ends it", file=out, flush=True)
    if args.open:
        import webbrowser

        webbrowser.open(server.url)
    try:
        server.wait()
    finally:
        server.stop()


def _skill(args, out):
    from pathlib import Path

    from zenthros import ui

    folder = Path(args.to) / "zenthros"
    for name, text in ui.skill_files().items():
        path = folder / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
    print(f"✓ {folder / 'SKILL.md'} and its reference/: your agents can read how to use Zenthros "
          "(and zenthros mcp, if you add it)", file=out)


# How old a call in your bucket must be for `clean --results` to take it once
# its job is no longer listed: one being sent now has no job yet.
RESULTS_AGE = "1h"


def _clean(args, out):
    from zenthros.remote.options import local_client, settings

    client = local_client()
    answer = {}
    # The containers first: asked for, when nothing else is, or before the
    # images and cached Pythons they may hold, which go after them. Results,
    # the cache and the store need no container engine.
    if args.containers or args.envs or args.images or not (args.results or args.cache or args.store):
        answer["containers"] = client.clean(dry_run=args.dry_run)
    if args.results:
        answer["results"] = client.clean_results(dry_run=args.dry_run, outputs=args.outputs)
        if settings().store:
            from zenthros import view

            answer["bucket"] = view.workspace().clean(RESULTS_AGE, dry_run=args.dry_run, outputs=args.outputs).calls
    if args.envs:
        answer["envs"] = client.clean_envs(dry_run=args.dry_run)
    if args.images:
        from zenthros import env

        answer["images"] = env.clean_images(dry_run=args.dry_run)
    if args.cache:
        from zenthros import cache

        answer["cache"] = cache.clean(args.older, dry_run=args.dry_run)
    if args.store:
        from zenthros import view

        report = view.workspace().clean(args.store, dry_run=args.dry_run)
        answer["store"] = report.calls
        answer["kept_cached"] = report.kept_cached
    verb = "would go" if args.dry_run else "removed"
    lines = [f"{what} {verb}: {', '.join(names)}" for what, names in answer.items() if names]
    _show(args, answer, "\n".join(lines) or "nothing to clean", out)


def entry():
    """The zenthros command. A Windows console that is not UTF-8 (output to a
    file or a pipe) has no ✓ and no █ of a job's log: a sign it cannot show is
    replaced, never the end of the command (zenthros.console, for the
    library's lines in a person's own program)."""
    for stream in (sys.stdout, sys.stderr):
        stream.reconfigure(errors="replace")
    sys.exit(main())


def main(argv=None, out=None):
    out = out or sys.stdout
    p = parser()
    args = p.parse_args(argv)
    try:
        if not run(args, out):
            p.print_help(out)
            return 2
        return getattr(args, "exit", 0)
    except KeyboardInterrupt:
        print(file=out)
        return 130
    except (ValueError, LookupError, PermissionError, RuntimeError, TimeoutError, ConnectionError) as exc:
        if os.environ.get("ZENTHROS_LOG_LEVEL", "").upper() == "DEBUG":
            raise
        message = str(exc).strip().splitlines() or [type(exc).__name__]
        print(f"✗ {message[0]}", file=out)
        for line in message[1:]:
            print(f"  {line}", file=out)
        return 1
    return 0


if __name__ == "__main__":
    entry()
