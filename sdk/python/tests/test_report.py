#!/usr/bin/env python3

# SPDX-License-Identifier: Apache-2.0

import importlib
import json
import os
import pathlib
import re
import unittest
from unittest import mock

from zenthros import errors
from zenthros.core import agent as agent_mod
from zenthros.core.report import KEPT_REPORTS, MAX_PAYLOAD_BYTES, Reporter, progress, report

from support import no_job

# zenthros.core.report is also the name of its function, in zenthros.core.
report_mod = importlib.import_module("zenthros.core.report")

IN_JOB = {"ZENTHROS_REPORT_ENDPOINT": "http://agent:9445", "ZENTHROS_JOB_ID": "job", "ZENTHROS_REPORT_TOKEN": "t"}


class Sent:
    """The agent's socket: records every POST."""

    def __init__(self, answers=None):
        self.calls = []
        self.answers = list(answers or [])

    def __call__(self, path, body, headers, timeout):
        self.calls.append((path, json.loads(body)))
        if self.answers:
            answer = self.answers.pop(0)
            if isinstance(answer, Exception):
                raise answer
            return answer
        return 202, json.dumps({"report_id": "r", "sequence": len(self.calls)}).encode()


class ReportSDKTest(unittest.TestCase):
    def test_publish_sends_complete_snapshot(self):
        sent = Sent()
        with mock.patch.dict(os.environ, IN_JOB), mock.patch.object(agent_mod.AgentClient, "_send", sent):
            r = Reporter(producer_id="worker-0")
            r.set("epoch", 1)
            r.set("accuracy", 0.9)
            receipt = r.publish()
        self.assertEqual(receipt["sequence"], 1)
        path, snapshot = sent.calls[0]
        self.assertEqual(path, "/v1/reports")
        self.assertEqual(snapshot["payload"], {"epoch": 1, "accuracy": 0.9})
        self.assertEqual(snapshot["kind"], "ExecutionReport")
        self.assertEqual(snapshot["producer_id"], "worker-0")
        self.assertEqual(snapshot["job_id"], "job")

    def test_past_what_the_hub_keeps_the_log_says_so_once(self):
        sent = Sent()
        with mock.patch.dict(os.environ, IN_JOB), mock.patch.object(agent_mod.AgentClient, "_send", sent), \
                mock.patch.dict(report_mod._published, clear=True), \
                self.assertLogs("zenthros.core.report", level="WARNING") as logged:
            for step in range(KEPT_REPORTS + 3):
                report({"step": step}, producer_id="trainer")
            report({"step": 0}, producer_id="other")
        self.assertEqual(len(logged.records), 1, logged.output)
        self.assertIn("trainer has published 1,001 reports", logged.output[0])
        self.assertIn("print()", logged.output[0])

    def test_the_sdk_keeps_the_hubs_count(self):
        contract = pathlib.Path(__file__).resolve().parents[3] / "operator" / "pkg" / "executionreport" / "contract.go"
        kept = re.search(r"KeptReports\s*=\s*(\d+)", contract.read_text())
        self.assertIsNotNone(kept)
        self.assertEqual(KEPT_REPORTS, int(kept.group(1)))

    def test_oneshot_report(self):
        sent = Sent()
        with mock.patch.dict(os.environ, IN_JOB), mock.patch.object(agent_mod.AgentClient, "_send", sent):
            report({"ok": True})
        self.assertEqual(sent.calls[0][1]["payload"], {"ok": True})

    def test_payload_too_large(self):
        with self.assertRaises(errors.PayloadTooLarge):
            report({"k": "x" * MAX_PAYLOAD_BYTES})

    def test_non_object_rejected(self):
        with self.assertRaises(errors.InvalidSnapshot):
            report([1, 2, 3])

    def test_strict_outside_a_job_raises_progress_drops(self):
        with no_job():
            with self.assertRaises(errors.ReportError):
                report({"n": 1})
            self.assertIsNone(progress({"n": 1}))

    def test_retries_transient_ingest_errors(self):
        sent = Sent([ConnectionRefusedError("Connection refused")] * 2)
        with mock.patch.dict(os.environ, IN_JOB), mock.patch.object(agent_mod.AgentClient, "_send", sent), \
                mock.patch("zenthros.core.agent.time.sleep"):
            data = report({"n": 1})
        self.assertEqual(len(sent.calls), 3)
        self.assertEqual(data["sequence"], 3)


if __name__ == "__main__":
    unittest.main()
