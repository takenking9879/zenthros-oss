#!/usr/bin/env python3

# SPDX-License-Identifier: Apache-2.0

"""What the code publishes with zenthros.report, in the notebook: a line
for each report, in the order they arrived, while result() waits; a column in a
map's table with each config's last report; and calls.reports(), one row
per config to compare them. Zenthros's own reports (the result digests) are
never shown.
"""
import io
import threading
import time
import unittest
from unittest import mock

from zenthros.jobs.client import latest_of
from zenthros.jobs.handle import JobStatus, ReportView
from zenthros.jobs.http import HTTPJobClient
from zenthros.remote.call import REPORTS_WAIT, RESULT_PRODUCER, RemoteCall, _ReportFollower, report_text
from zenthros.remote.spread import MapCalls

from support import FakeAPI


def view(producer, payload, sequence, arrival=0):
    return ReportView(job_id="j", producer_id=producer, payload=payload, sequence=sequence, arrival=arrival)


class Stored:
    """The hub's reports of a job: reports_after answers those after a
    cursor, a page at a time, as GET .../reports?after= does."""

    def __init__(self, page=100):
        self.views, self.page, self.reads = [], page, 0

    def add(self, producer, payload, sequence):
        arrival = len(self.views) + 1
        self.views.append(ReportView(job_id="j", producer_id=producer, payload=payload, sequence=sequence,
                                     report_id=f"r{arrival}", arrival=arrival))

    def reports_after(self, name, after=0, wait=0, cut=None):
        self.reads += 1
        newer = [v for v in self.views if v.arrival > after]
        return newer[:self.page], len(newer) > self.page


class LatestOfTest(unittest.TestCase):
    """latest_of ranks as the hub does (executionreport.Outranks)."""

    def test_a_later_attempt_then_a_final_then_the_highest_sequence(self):
        attempt1 = 1 << 32
        final = ReportView(job_id="j", producer_id="p", payload={"n": "final"}, sequence=4, final=True)
        stale = view("p", {"n": "stale"}, 5)
        retry = view("p", {"n": "retry"}, attempt1 + 1)
        other = view("q", {"n": "q"}, 2)
        self.assertEqual([v.payload["n"] for v in latest_of([final, stale, other])], ["final", "q"])
        self.assertEqual([v.payload["n"] for v in latest_of([stale, final, retry, other])], ["retry", "q"])
        self.assertEqual([v.payload["n"] for v in latest_of([view("p", {"n": 2}, 2), view("p", {"n": 1}, 1)])], [2])


class TextTest(unittest.TestCase):
    def test_a_payload_in_one_short_line(self):
        self.assertEqual(report_text({"epoch": 3, "loss": 0.213412345}), "epoch=3 · loss=0.2134")
        self.assertEqual(report_text({"m": {"auc": 0.9}}), 'm={"auc": 0.9}')
        self.assertLessEqual(len(report_text({"x": "y" * 1000})), 160)


class FollowerTest(unittest.TestCase):
    def follower(self, stored, name="zr-entrenar-1"):
        call = mock.Mock(spec=["_client", "name", "_end_reports", "handle"])
        call.name, call._client = name, stored
        call._end_reports = lambda: stored.reports_after(name, 0)[0]
        out = io.StringIO()
        return _ReportFollower(call, poll_seconds=0.01, out=out), out

    def test_every_report_once_in_the_order_they_arrived(self):
        stored = Stored()
        follower, out = self.follower(stored)
        follower.check()
        stored.add("host-a", {"epoch": 1}, 1)
        follower.check()
        # Two epochs between looks: both are lines, the first one too.
        stored.add("host-a", {"epoch": 2}, 2)
        stored.add(f"{RESULT_PRODUCER}-g1", {"sha256": "abc"}, 1)
        stored.add("host-a", {"epoch": 3}, 3)
        follower.check()
        follower.check()
        self.assertEqual(out.getvalue().splitlines(), ["zenthros: zr-entrenar-1 · epoch=1",
                                                       "zenthros: zr-entrenar-1 · epoch=2",
                                                       "zenthros: zr-entrenar-1 · epoch=3"])

    def test_a_look_reads_every_page_and_asks_after_the_last_it_saw(self):
        stored = Stored(page=2)
        for epoch in range(1, 6):
            stored.add("host-a", {"epoch": epoch}, epoch)
        follower, out = self.follower(stored)
        follower.check()
        self.assertEqual(stored.reads, 3)
        self.assertEqual(len(out.getvalue().splitlines()), 5)
        follower.check()
        self.assertEqual(stored.reads, 4)
        self.assertEqual(len(out.getvalue().splitlines()), 5)

    def test_the_last_look_shows_only_what_came_since(self):
        stored = Stored()
        stored.add("host-a", {"epoch": 1}, 1)
        follower, out = self.follower(stored)
        follower.check()
        stored.add("host-a", {"epoch": 2}, 2)
        follower.last_look()
        self.assertEqual(out.getvalue().splitlines(), ["zenthros: zr-entrenar-1 · epoch=1",
                                                       "zenthros: zr-entrenar-1 · epoch=2"])

    def test_a_map_says_which_task(self):
        stored = Stored()
        stored.add("task-0", {"loss": 0.5}, 1)
        stored.add("task-1", {"loss": 0.7}, 1)
        follower, out = self.follower(stored)
        follower.check()
        self.assertEqual(out.getvalue().splitlines(), ["zenthros: zr-entrenar-1 task 0 · loss=0.5",
                                                       "zenthros: zr-entrenar-1 task 1 · loss=0.7"])

    def test_a_failing_read_is_skipped_and_the_next_one_shown(self):
        stored = Stored()
        stored.add("host-a", {"epoch": 4}, 1)
        answers = [OSError("api down")]

        def reports_after(name, after=0, wait=0, cut=None):
            if answers:
                raise answers.pop()
            return Stored.reports_after(stored, name, after)

        call = mock.Mock(spec=["_client", "name", "handle"])
        call.name, call._client, call.handle.last = "zr-x", mock.Mock(reports_after=reports_after), JobStatus(phase="Running")
        out = io.StringIO()
        follower = _ReportFollower(call, poll_seconds=0.01, first_look=0.01, out=out)
        follower.start()
        time.sleep(0.2)
        follower.stop()
        follower.join(1)
        self.assertFalse(follower.is_alive())
        self.assertEqual(out.getvalue().splitlines(), ["zenthros: zr-x · epoch=4"])


class HeldTest(unittest.TestCase):
    """The hub answers a read of reports when the next one comes: a report
    shows at once, a short call asks nothing, and the end of a call ends the
    read it holds."""

    def setUp(self):
        self.api = FakeAPI()
        self.addCleanup(self.api.close)
        self.asked, self.give = threading.Event(), threading.Event()
        page = {"reports": [{"job_id": "zr-x", "producer_id": "p", "report_id": "r1", "sequence": 1, "arrival": 1,
                             "payload": {"epoch": 1}}], "more": False}

        def held(body):
            again = "after=1" in self.api.requests[-1]["path"]
            self.asked.set()
            self.give.wait(10)
            return 200, {"reports": [], "more": False} if again else page

        self.api.routes[("GET", "/v1/workspaces/risk/jobs/zr-x/reports")] = held
        self.call = mock.Mock(spec=["_client", "name", "handle"])
        self.call.name, self.call.handle.last = "zr-x", JobStatus(phase="Running")
        self.call._client = HTTPJobClient(self.api.url, "risk", "t")
        self.out = io.StringIO()
        self.addCleanup(self.give.set)

    def test_a_report_shows_when_it_comes(self):
        follower = _ReportFollower(self.call, first_look=0.01, out=self.out)
        follower.start()
        self.assertTrue(self.asked.wait(5))
        self.assertIn(f"timeoutSeconds={REPORTS_WAIT}", self.api.requests[-1]["path"])
        self.assertEqual(self.out.getvalue(), "")
        self.give.set()
        deadline = time.monotonic() + 2
        while not self.out.getvalue() and time.monotonic() < deadline:
            time.sleep(0.01)
        self.assertEqual(self.out.getvalue(), "zenthros: zr-x · epoch=1\n")
        follower.stop()

    def test_the_end_of_the_call_ends_the_read_it_holds(self):
        follower = _ReportFollower(self.call, first_look=0.01, out=self.out)
        follower.start()
        self.assertTrue(self.asked.wait(5))
        began = time.monotonic()
        follower.stop()
        self.assertLess(time.monotonic() - began, 0.5)
        follower.join(3)
        self.assertFalse(follower.is_alive(), "its read at the hub was still held")
        self.assertEqual(self.out.getvalue(), "")

    def test_a_short_call_asks_nothing(self):
        follower = _ReportFollower(self.call, first_look=5, out=self.out)
        follower.start()
        time.sleep(0.05)
        follower.stop()
        follower.join(1)
        self.assertEqual(self.api.requests, [])


class WaitsForTest(unittest.TestCase):
    """A call that does not start says why, once: it sat silent while the
    machine ran another job."""

    def shown(self, *statuses, seconds=0.4, machine="ux-pc1"):
        call = mock.Mock(spec=["_client", "name", "handle", "one_machine"])
        call.name, call._client, call.one_machine = "zr-x", Stored(), machine
        out, err = io.StringIO(), io.StringIO()
        with mock.patch("zenthros.remote.call.SAY_WAITING_AFTER", 0.1):
            follower = _ReportFollower(call, poll_seconds=0.01, first_look=0.02, out=out, err=err)
            call.handle.last = statuses[0]
            follower.start()
            for status in statuses:
                call.handle.last = status
                time.sleep(seconds / len(statuses))
            follower.stop()
            follower.join(1)
        return err.getvalue().splitlines()

    @staticmethod
    def waiting(code, reason="", message="", phase="Pending"):
        # As the hub's wait answers: the job without its spec.
        return JobStatus(phase=phase, waiting_for=code, reason=reason, message=message, job={"metadata": {}, "status": {}})

    def test_a_busy_machine_is_said_once_by_its_name(self):
        self.assertEqual(self.shown(self.waiting("no_free_slot", "EXCLUSIVE_QUEUED")),
                         ["zenthros: zr-x waits: ux-pc1 is busy with another job"])

    def test_nothing_is_asked_of_the_hub_before_the_job_runs(self):
        """The hub's first answer may come after the first look: asked then
        for its reports, a queued job held that read for 25 s and its user
        was told nothing."""
        with mock.patch.object(Stored, "reports_after") as asked:
            self.assertEqual(self.shown(None, *[self.waiting("no_free_slot")] * 3),
                             ["zenthros: zr-x waits: ux-pc1 is busy with another job"])
            asked.assert_not_called()
            asked.return_value = [], False
            self.shown(None, self.waiting("", phase="Running"))
            asked.assert_called()

    def test_each_thing_it_waits_for_is_said(self):
        self.assertEqual(self.shown(self.waiting("machine_starting"), self.waiting("no_free_slot"), machine=""),
                         ["zenthros: zr-x waits: its machine is starting",
                          "zenthros: zr-x waits: every machine it may run on is busy"])

    def test_what_the_hub_says_and_a_machine_that_is_away(self):
        self.assertEqual(self.shown(self.waiting("spend_cap", message="the Workspace's budget is spent")),
                         ["zenthros: zr-x waits: the Workspace's budget is spent"])
        self.assertEqual(self.shown(self.waiting("no_free_slot", "BACKEND_UNAVAILABLE")),
                         ["zenthros: zr-x waits: ux-pc1 is not connected"])

    def test_a_job_that_starts_soon_or_waits_for_the_hub_says_nothing(self):
        running = self.waiting("", phase="Running")
        self.assertEqual(self.shown(self.waiting("no_free_slot"), *[running] * 9), [])
        self.assertEqual(self.shown(self.waiting("admission_queue")), [])


class MapReportsTest(unittest.TestCase):
    def calls(self):
        # The hub answers each producer's latest (GET .../reports/latest),
        # its rank, whatever order the reports arrived in.
        first_reports = [view("task-0", {"loss": 0.5}, 2), view("task-1", {"loss": 0.4}, 1),
                         view("task-0", {"loss": 0.99}, 1), view(f"{RESULT_PRODUCER}-g1-0", {"sha256": "x"}, 1)]
        second_reports = [view("task-0", {"loss": 0.9}, 1)]
        first = RemoteCall("zr-v-a", "s3://b/a", handle=mock.Mock(latest_reports=lambda: latest_of(first_reports)),
                           client=object(), blob_store=None)
        second = RemoteCall("zr-v-b", "s3://b/b", handle=mock.Mock(latest_reports=lambda: latest_of(second_reports)),
                            client=object(), blob_store=None)
        for c in (first, second):
            c.status = lambda: "Running"
        configs = [{"lr": 0.1}, {"lr": 0.2}, {"lr": 0.3}]
        return MapCalls(configs, [("aws-spot", [0, 2], first), ("mi-pc", [1], second)])

    def test_the_table_has_each_configs_last_report(self):
        table = repr(self.calls()).splitlines()
        self.assertIn("report", table[1])
        self.assertTrue(table[2].endswith("loss=0.5"), table)
        self.assertTrue(table[3].endswith("loss=0.9"), table)
        self.assertTrue(table[4].endswith("loss=0.4"), table)

    def test_reports_one_row_per_config(self):
        rows = self.calls().reports()
        rows = rows.to_dict("records") if hasattr(rows, "to_dict") else rows
        self.assertEqual(rows, [{"config": 0, "on": "aws-spot", "lr": 0.1, "loss": 0.5},
                                {"config": 1, "on": "mi-pc", "lr": 0.2, "loss": 0.9},
                                {"config": 2, "on": "aws-spot", "lr": 0.3, "loss": 0.4}])


class WaitTest(unittest.TestCase):
    def test_result_follows_the_reports_while_it_follows_the_log(self):
        # job_cost as a client without zenthros-api answers: no price.
        call = RemoteCall("zr-x", "s3://b/p", handle=mock.Mock(last=None), client=mock.Mock(**{"job_cost.return_value": None}),
                          blob_store=None)
        call._collect = lambda failure: (True, 1)
        with mock.patch("zenthros.remote.call._ReportFollower") as follower, \
                mock.patch("zenthros.remote.call._LogFollower"):
            self.assertEqual(call.result(), 1)
        follower.assert_called_once()
        follower.return_value.stop.assert_called_once()
        with mock.patch("zenthros.remote.call._ReportFollower") as quiet:
            again = RemoteCall("zr-y", "s3://b/p", handle=mock.Mock(last=None), client=mock.Mock(), blob_store=None)
            again._collect = lambda failure: (True, 1)
            again.result(stream_logs=False)
        quiet.assert_not_called()


if __name__ == "__main__":
    unittest.main()
