# SPDX-License-Identifier: Apache-2.0

"""JobHandle and report view types."""

import calendar
import time
from dataclasses import dataclass, field
from typing import Optional

from zenthros import errors

# Lifecycle phases as returned by public zctl get (and the fake).
QUEUED = "Queued"
PENDING = "Pending"
RUNNING = "Running"
SUCCEEDED = "Succeeded"
FAILED = "Failed"
CANCELLED = "Cancelled"

TERMINAL_PHASES = frozenset({SUCCEEDED, FAILED, CANCELLED})


def seconds_at(stamp):
    """Epoch seconds of a Kubernetes timestamp (2026-10-19T08:00:00Z); None when unset."""
    try:
        return calendar.timegm(time.strptime(stamp or "", "%Y-%m-%dT%H:%M:%SZ"))
    except ValueError:
        return None

# Non-terminal reasons: wait on the same handle. Failed + these is JobFailed.
WORKER_LOST = "WORKER_LOST"
PREEMPTED = "PREEMPTED"
MACHINE_LIFETIME = "MACHINE_LIFETIME"
RESCHEDULE_REASONS = frozenset({WORKER_LOST, PREEMPTED, MACHINE_LIFETIME})
# A failure of the job's own process, not of what it ran on (the
# controller's v1.ProcessFailure): what retries= runs again, and what is the
# code's to explain. OOM_KILLED: the agent saw the kernel kill it for memory.
PROCESS_FAILED = "PROCESS_FAILED"
OOM_KILLED = "OOM_KILLED"
SERVICE_ENDED = "SERVICE_ENDED"
PROCESS_FAILURES = frozenset({PROCESS_FAILED, OOM_KILLED, SERVICE_ENDED})


@dataclass
class ReportView:
    """One ExecutionReport snapshot as read by JobHandle.reports(). arrival
    numbers the reports in the order the hub took them (0 where none
    numbers them): a reader asks for those after the last it saw."""

    job_id: str
    producer_id: str
    payload: dict
    artifacts: list = field(default_factory=list)
    final: bool = False
    produced_at: str = ""
    report_id: str = ""
    sequence: int = 0
    arrival: int = 0


# A Service's condition: True while every endpoint it declares is published.
SERVICE_READY = "ServiceReady"


@dataclass
class Endpoint:
    """Where a running Service answers (status.endpoints). url is the run's:
    a re-run or a replacement machine publishes another."""

    name: str = ""
    url: str = ""
    port: int = 0
    scope: str = ""  # Public | Private | Cluster
    backend: str = ""
    attempt: int = 0
    ready_at: str = ""


def endpoints_from_status(status):
    return [Endpoint(name=str(e.get("name") or ""), url=str(e.get("url") or ""), port=int(e.get("port") or 0),
                     scope=str(e.get("scope") or ""), backend=str(e.get("backend") or ""),
                     attempt=int(e.get("attempt") or 0), ready_at=str(e.get("readyAt") or ""))
            for e in (status.get("endpoints") or []) if isinstance(e, dict)]


@dataclass
class JobStatus:
    """One poll of a job. status() stays a phase string for callers.

    message, reasons, conditions and members are the job's status as
    stored, word for word (zctl get zj NAME -o json).
    """

    phase: str = QUEUED
    reason: str = ""
    generation: int = 0
    progress_phase: str = ""
    worker_lost_retries: int = 0
    message: str = ""
    reasons: list = field(default_factory=list)
    conditions: list = field(default_factory=list)
    members: list = field(default_factory=list)
    # children: the groups this job spawned (status.children), each with
    # its children's phases and words.
    children: list = field(default_factory=list)
    restarts: int = 0
    # A Service's: where it answers now, and whether every endpoint is
    # published (the ServiceReady condition, whose reason says why not).
    endpoints: list = field(default_factory=list)
    lifecycle: str = ""
    # cleanup_pending: the job reads Cancelled while its backend may still
    # run the workload (the controller has not cancelled it there yet; the
    # Cleanup condition says why, when the backend refused or cannot be
    # reached).
    cleanup_pending: bool = False
    # What the workload's process returned, once it ended and returned one: a
    # machine that was lost has none (reason says so).
    exit_code: Optional[int] = None
    # What a job not sent to a machine yet waits for, as the hub works it
    # out: upstream, machine_starting, no_free_slot, workspace_limit,
    # spend_cap, no_candidate or admission_queue; "" once it was sent.
    waiting_for: str = ""
    # Where a failed job's failure came from, as the hub works it out: job
    # (its code, image, request or a limit it reached), cloud, hub or
    # unknown; "" for a job that has not failed.
    cause: str = ""
    # The stored job this status was read from (zenthros-api's wait answers
    # its metadata and status): what ended a call is read from it, not asked
    # for again. None where the client answers phases.
    job: Optional[dict] = field(default=None, compare=False, repr=False)

    def is_reschedule_wait(self):
        if self.phase in TERMINAL_PHASES:
            return False
        return self.reason in RESCHEDULE_REASONS

    def service_ready(self):
        """The ServiceReady condition as a dict, or None."""
        return next((c for c in self.conditions if isinstance(c, dict) and c.get("type") == SERVICE_READY), None)


def as_job_status(value):
    if isinstance(value, JobStatus):
        return value
    if isinstance(value, dict):
        return JobStatus(
            phase=str(value.get("phase") or QUEUED),
            reason=str(value.get("reason") or ""),
            generation=int(value.get("generation") or 0),
            progress_phase=str(value.get("progress_phase") or ""),
            worker_lost_retries=int(value.get("worker_lost_retries") or 0),
        )
    if value is None or value == "":
        return JobStatus(phase=QUEUED)
    return JobStatus(phase=str(value))


class JobHandle:
    """Lifecycle handle. Concrete clients implement the methods."""

    def __init__(self, job_id, client):
        self.job_id = job_id
        self._client = client
        # The last log followed with logs(follow=True).
        self.followed = None
        # The last status wait() read: the job's end, once it returned or
        # raised for it.
        self.last = None

    def status(self):
        return self._client.status(self.job_id)

    def job_status(self):
        return as_job_status(self._client.job_status(self.job_id))

    def wait(self, timeout=None, on_reschedule=None, cancel_on_timeout=False, until=None):
        """Block until the job ends, or until(status) says what the caller
        waits for is there. Past timeout, raise WaitTimeout; the job keeps
        running unless cancel_on_timeout. self.last is the last status it
        read."""
        return self._client.wait(self.job_id, timeout=timeout, on_reschedule=on_reschedule,
                                 cancel_on_timeout=cancel_on_timeout, on_status=self._saw, until=until)

    def _saw(self, status):
        self.last = status

    def cancel(self):
        """Stop the job and keep it as Cancelled."""
        return self._client.cancel(self.job_id)

    def delete(self):
        """Remove the job; its workload is cancelled first."""
        return self._client.delete(self.job_id)

    def logs(self, tail=None, follow=False, to=None):
        """The end of the job's log as text: its last 512 KiB from the start
        of a line, or its last tail lines; what it leaves out said on a line.
        follow=True: that, then each line as it is written until the job
        ends, to iterate (close() or a with block stops it). to="x.log": the
        whole log into that file, its path returned: with logs=, from its
        bucket and the machine; without, all the machine keeps (50 MiB).
        Once the machine is gone, a job with logs= is read from its bucket."""
        from zenthros.remote import savedlogs

        if to is not None:
            if follow or tail is not None:
                raise errors.ValidationError("logs(to=) writes the whole log: no tail= or follow= with it")
            return savedlogs.save(self._client, self.job_id, to)
        if follow:
            from zenthros.jobs.follow import FollowedLog, job_ended

            # result() goes on from where it got, not from the log's end again.
            self.followed = FollowedLog(self._client, self.job_id, lambda: job_ended(self._client, self.job_id), tail=tail)
            return self.followed
        return savedlogs.end_of_log(self._client, self.job_id, tail)

    def reports(self):
        """Every report the job sent, in the order they arrived: its story
        (an epoch, a step each), the first and the newest 1,000 of each
        producer in each attempt."""
        return self._client.reports(self.job_id)

    def latest_reports(self):
        """Each producer's latest report: of its newest attempt, a final one
        before the others, then the highest sequence."""
        return self._client.latest_reports(self.job_id)

    def artifacts(self):
        return self._client.artifacts(self.job_id)


def template_of(obj):
    """A stored ZenthrosJob's spec.workload.template (camelCase), {} without one."""
    return (((obj or {}).get("spec") or {}).get("workload") or {}).get("template") or {}


def output_of(obj):
    """Where a stored job's outputs go (its artifacts.output), "" for a job
    with no bucket: it carries what it needs in its own files."""
    return str((template_of(obj).get("artifacts") or {}).get("output") or "")


def status_from_object(obj):
    """JobStatus from a stored ZenthrosJob (zctl get zj NAME -o json)."""
    status = obj.get("status") or {}
    reasons = [r for r in (status.get("reasons") or []) if isinstance(r, dict)]
    progress = status.get("progress") or {}
    return JobStatus(
        phase=str(status.get("phase") or QUEUED),
        reason=str(reasons[0].get("code") or "") if reasons else "",
        generation=int((obj.get("metadata") or {}).get("generation") or 0),
        progress_phase=str(progress.get("phase") or ""),
        worker_lost_retries=int(status.get("workerLostRetries") or 0),
        message=str(status.get("message") or ""),
        reasons=reasons,
        conditions=list(status.get("conditions") or []),
        members=list(status.get("members") or []),
        children=list(status.get("children") or []),
        restarts=int(status.get("restarts") or 0),
        endpoints=endpoints_from_status(status),
        lifecycle=str(status.get("lifecycle") or ""),
        cleanup_pending=_cleanup_pending(obj, status),
        exit_code=status.get("exitCode"),
        waiting_for=str(obj.get("waitingFor") or ""),
        cause=str(obj.get("cause") or ""),
        job=obj,
    )


def ran(obj):
    """(start, end), in epoch seconds, of a stored job's run: from its first
    run's start (status.firstStartTime, which neither a re-run nor a lost
    machine moves) to its end. end is None while it runs, start before it
    started."""
    status = obj.get("status") or {}
    return seconds_at(status.get("firstStartTime") or status.get("startTime")), seconds_at(status.get("completionTime"))


def runs_of(obj):
    """Each run of a stored job, oldest first: those that ended and were run
    again (its process failed, its machine was lost: status.attempts), then
    the one it is on, once that one started. Each is its machine (the
    backend's ID), when it started and ended (ended None while it runs), and
    how it ended."""
    status = obj.get("status") or {}
    runs = [{"machine": a.get("backend") or "", "started": a.get("startTime"), "ended": a.get("endTime"),
             "how": a.get("message") or ""} for a in status.get("attempts") or []]
    phase = status.get("phase")
    if status.get("startTime") and (phase == RUNNING or phase in TERMINAL_PHASES):
        how = phase.lower()
        if phase == FAILED and status.get("reasons"):
            how += f" ({status['reasons'][0].get('code')})"
        runs.append({"machine": (status.get("lease") or {}).get("backendID") or "", "started": status["startTime"],
                     "ended": status.get("completionTime"), "how": how})
    return runs


# The controller's marks that a cancelled job's workload is gone
# (api/v1 CleanupPending reads the same two).
WORKLOAD_CLEANED = "zenthros.ai/gc-workload-cleaned"
ORPHAN_REAPED = "zenthros.ai/gc-orphan-reaped"


def _cleanup_pending(obj, status):
    if status.get("phase") != CANCELLED:
        return False
    annotations = (obj.get("metadata") or {}).get("annotations") or {}
    return WORKLOAD_CLEANED not in annotations and ORPHAN_REAPED not in annotations
