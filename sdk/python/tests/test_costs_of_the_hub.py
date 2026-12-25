# SPDX-License-Identifier: Apache-2.0

"""What each question costs the hub and the store, counted: requests, bytes
and connections. A listing is as big as what it shows, not as what the
Workspace holds; a set of results takes one look at the reports and few
connections; what is written over and over is not written whole each time.
"""

import contextlib
import io
import json
import os
import socketserver
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler
from types import SimpleNamespace
from unittest import mock
from urllib.parse import parse_qs, urlsplit

from zenthros import errors, remote, tools
from zenthros.core.storage import AT_ONCE, MemoryBlobStore
from zenthros.fanout import Group
from zenthros.jobs.http import HTTPJobClient, PresignedBlobStore
from zenthros.jobs.wire import WIRE
from zenthros.pipeline import PipelineRun, StepRun
from zenthros.remote import call as remote_call
from zenthros.remote import carried, runner, servicelist

from support import machine_side

STORED = 1000


class Server:
    """A hub, or a store: answers by answer(method, path, body) -> (status,
    bytes), and counts what it was asked, the connections and the bytes."""

    def __init__(self, answer):
        outer = self
        self.asked, self.connections, self.sent = [], 0, 0

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def setup(self):
                super().setup()
                outer.connections += 1

            def serve(self):
                body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
                outer.asked.append((self.command, self.path))
                status, answered = answer(self.command, self.path, body)
                outer.sent += len(answered)
                self.send_response(status)
                self.send_header("Content-Length", str(len(answered)))
                self.send_header("Zenthros-Wire", str(WIRE))
                self.end_headers()
                self.wfile.write(answered)

            do_GET = do_PUT = do_POST = do_DELETE = serve

            def log_message(self, *_):
                pass

        self.server = socketserver.ThreadingTCPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        threading.Thread(target=self.server.serve_forever, args=(0.02,), daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"

    def close(self):
        self.server.shutdown()
        self.server.server_close()


def _job(number, phase="Succeeded", service=False):
    return {"metadata": {"name": f"j-{number:04}", "creationTimestamp": f"2026-05-01T{number // 60:02}:{number % 60:02}:00Z"},
            "spec": {"workload": {"template": {"image": "python:3.13", **({"service": {"ports": []}} if service else {})}}},
            "status": {"phase": phase}}


class TheHubsAnswers(unittest.TestCase):
    """A Workspace of 1,000 jobs, one of them a Service."""

    def setUp(self):
        self.jobs = [_job(number) for number in range(STORED - 1)] + [_job(STORED - 1, "Running", service=True)]
        self.hub = Server(self.answer)
        self.addCleanup(self.hub.close)
        self.client = HTTPJobClient(self.hub.url, "risk", "t")

    def answer(self, _method, path, _body):
        """As pkg/api listJobs answers (TestAListOfJobsIsAsBigAsWhatItShows)."""
        parts, query = urlsplit(path), {key: value[0] for key, value in parse_qs(urlsplit(path).query).items()}
        if parts.path.endswith("/jobs"):
            if "newest" in query:
                return 200, json.dumps({"items": self.jobs[::-1][:int(query["newest"])], "total": len(self.jobs)}).encode()
            found = [job for job in self.jobs if query.get("live") != "true" or job["status"]["phase"] == "Running"]
            at, size = int(query.get("continue") or 0), int(query["limit"])
            return 200, json.dumps({"items": found[at:at + size],
                                    "metadata": {"continue": str(at + size) if at + size < len(found) else ""}}).encode()
        if parts.path.endswith("/costs"):
            return 200, json.dumps({"since": query["since"], "jobs": [], "total": 0, "currency": "", "unpriced": 0, "basis": ""}).encode()
        if parts.path.endswith("/backends"):
            return 200, b'{"backends": [], "includesOffline": true}'
        return 404, b'{"kind": "Status", "code": 404, "message": "no"}'

    def test_a_table_of_twenty_jobs_brings_twenty(self):
        with mock.patch.object(tools, "project_clients", return_value=[self.client]):
            shown = tools.jobs(limit=20)
        self.assertEqual((len(shown["jobs"]), shown["total"], shown["next_cursor"]), (20, STORED, 20))
        self.assertEqual(shown["jobs"][0]["job"], f"j-{STORED - 1:04}")
        self.assertLess(self.hub.sent, 20 * 400)
        self.assertLessEqual(len(self.hub.asked), 3, "the jobs, their machines and what they cost")

    def test_the_services_are_found_without_what_ended(self):
        with remote.configure(client=self.client):
            [service] = servicelist.services()
        self.assertEqual(service.name, f"j-{STORED - 1:04}")
        self.assertLess(self.hub.sent, 1000)

    def test_a_page_past_what_the_hub_gives_at_once_is_still_there(self):
        with mock.patch.object(tools, "project_clients", return_value=[self.client]):
            shown = tools.jobs(limit=20, cursor=900)
        self.assertEqual([row["job"] for row in shown["jobs"]][:2], ["j-0099", "j-0098"])


class TheStoresConnections(unittest.TestCase):
    """Through the hub's signed URLs."""

    def setUp(self):
        self.held = {}
        self.store = Server(self.answer)
        self.addCleanup(self.store.close)
        self.blobs = PresignedBlobStore(SimpleNamespace(
            timeout=5, presign=lambda uri, method, after="", size=None: {"url": f"{self.store.url}/{uri[5:]}?s=1", "method": method}))

    def answer(self, method, path, body):
        if method == "PUT":
            self.held[path] = body
            return 200, b""
        return (200, self.held[path]) if path in self.held else (404, b"")

    def test_one_object_after_another_goes_on_the_same_connection(self):
        for number in range(10):
            self.blobs.put(f"s3://b/{number}", b"x" * number)
            self.assertEqual(self.blobs.get(f"s3://b/{number}"), b"x" * number)
        self.assertEqual((len(self.store.asked), self.store.connections), (20, 1))

    def test_many_are_read_at_once(self):
        uris = [f"s3://b/{number}" for number in range(60)]
        for uri in uris[1:]:
            self.blobs.put(uri, uri.encode())
        self.assertEqual(self.blobs.get_all(uris), {uri: uri.encode() for uri in uris[1:]})
        self.assertLessEqual(self.store.connections, 1 + AT_ONCE)

    def test_a_file_cut_short_is_not_taken_for_whole(self):
        def cut(answer, into, _size):
            into.write(answer.read(3))
        self.blobs.put("s3://b/f", b"123456789")
        with tempfile.TemporaryDirectory() as folder, mock.patch("zenthros.jobs.http.shutil.copyfileobj", cut), \
                self.assertRaises(errors.TransientError):
            self.blobs.get_file("s3://b/f", f"{folder}/f")
        self.assertEqual(self.blobs.get("s3://b/f"), b"123456789", "the next one starts clean")


class AMapsResults(unittest.TestCase):
    def test_what_is_missing_is_looked_for_once_not_once_each(self):
        reads = []
        client = SimpleNamespace(latest_reports=lambda name: reads.append(name) or [], source_of=lambda *_: self.fail("the job's code"))
        in_store = carried.ReportedStore(client, "m", MemoryBlobStore())
        in_store.behind.put("s3://b/m/results/3.pkl", b"3")
        self.assertEqual(in_store.get_all([f"s3://b/m/results/{i}.pkl" for i in range(64)]), {"s3://b/m/results/3.pkl": b"3"})
        self.assertEqual(carried.CarriedStore(client).get_all([f"{carried.ROOT}/m/results/{i}.pkl" for i in range(64)]), {})
        self.assertEqual(reads, ["m", "m"], "one look at the reports for each map")


class Interrupted(unittest.TestCase):
    def test_ctrl_c_cancels_no_call_that_had_ended(self):
        """A pipeline at its third step, of a hundred: the two that ended are
        not asked for again. One seen ended whose result nobody took keeps its
        job, and the machine made for it goes."""
        def step(name, phase=None):
            handle = mock.Mock(last=phase and mock.Mock(phase=phase), followed=None)
            call = remote_call.RemoteCall(name, "s3://b/x", handle, mock.Mock(), MemoryBlobStore())
            call._release = released = mock.Mock()
            return call, released
        (one, _), (two, _), (three, freed), (seen, seen_freed) = step("a"), step("b"), step("c"), step("d", "Succeeded")
        one._outcome = two._outcome = True, 1
        three.handle.wait.side_effect = KeyboardInterrupt
        run = PipelineRun("pipe", "a1b2c3", [StepRun(call.name, "run", call=call) for call in (one, two, three, seen)])
        with self.assertRaises(KeyboardInterrupt), contextlib.redirect_stderr(io.StringIO()) as said:
            run.result()
        self.assertEqual([call.handle.cancel.call_count for call in (one, two, three, seen)], [0, 0, 1, 0])
        self.assertEqual((freed.call_count, seen_freed.call_count), (1, 1))
        self.assertIn("d had ended", said.getvalue())

    def test_ctrl_c_in_gather_stops_every_call(self):
        class Call(remote_call.RemoteCall):
            def __init__(self, name, does):
                super().__init__(name, "s3://b/x", mock.Mock(last=None), mock.Mock(), MemoryBlobStore())
                self.does, self.cancelled = does, False

            def result(self):
                return self.does()

            def cancel(self):
                self.cancelled = True

        def stop():
            raise KeyboardInterrupt
        done, waiting, later = Call("a", lambda: 1), Call("b", stop), Call("c", lambda: 3)
        with self.assertRaises(KeyboardInterrupt), contextlib.redirect_stderr(io.StringIO()) as said:
            remote.gather(done, waiting, later)
        self.assertEqual([call.cancelled for call in (done, waiting, later)], [False, True, True])
        self.assertIn("c cancelled", said.getvalue())

    def test_whatever_gather_takes_stops(self):
        steps = [mock.Mock(), mock.Mock()]
        steps[0]._leave.side_effect = KeyboardInterrupt
        run = PipelineRun("pipe", "a1b2c3", [StepRun("prep", "run", call=steps[0]), StepRun("train", "run", call=steps[1])])
        for wait in (run.result, lambda: remote.gather(Group("g", 0, []), run)):
            with self.assertRaises(KeyboardInterrupt), mock.patch.object(Group, "result"):
                wait()
            for step in steps:
                step._on_interrupt.assert_called_with(True)
                step.reset_mock()
        with self.assertRaises(KeyboardInterrupt), mock.patch.object(Group, "result", side_effect=KeyboardInterrupt):
            remote.gather(Group("g", 0, []))


@machine_side
class ACommandsLog(unittest.TestCase):
    def test_a_long_log_is_saved_the_less_often_the_longer_it_is(self):
        # 40 looks, every apart, at a log that already holds 4 MiB and grows.
        sent = []
        reads, writes = os.pipe()
        self.addCleanup(os.close, writes)
        with open(reads, "rb", buffering=0) as pipe:
            store = SimpleNamespace(put=lambda _uri, raw: sent.append(len(raw)))
            now = [1000.0]
            with mock.patch.object(runner.time, "monotonic", lambda: now[0]), \
                    mock.patch.object(runner.threading.Thread, "start"):
                log = runner._SavedLog(pipe, lambda _chunk: None, "s3://b/log", store, io.StringIO(), every=30)
                log.kept += b"x" * (4 << 20)
                looks = []

                def look(_wait):
                    looks.append(1)
                    now[0] += 30
                    log.unsaved = True
                    return len(looks) < 40
                with mock.patch.object(log, "_read", look), mock.patch.object(runner.select, "select", lambda *_: ([], [], [])):
                    log._copy()
        self.assertLessEqual(sum(sent), 40 * (1 << 20) * 1.1, "1 MiB each every seconds at most")
        self.assertGreater(len(sent), 5)


if __name__ == "__main__":
    unittest.main()
