# SPDX-License-Identifier: Apache-2.0

"""What a function's runner loads as it starts, and what it says when the
function left threads running after it returned."""

import os
import subprocess
import sys
import textwrap
import unittest
from pathlib import Path
from unittest import mock

import zenthros
from zenthros.remote import runner

SDK = str(Path(__file__).resolve().parents[1])


def run_python(code):
    """code run by this Python in a process of its own, with the SDK."""
    env = {**os.environ, "PYTHONPATH": SDK}
    return subprocess.run([sys.executable, "-c", textwrap.dedent(code)], capture_output=True, text=True, env=env,
                          timeout=60, check=True).stdout


def loaded(statement):
    return set(run_python(f"{statement}\nimport sys\nprint(' '.join(m for m in sys.modules if m.startswith('zenthros')))")
               .split())


class LoadsWhatItUses(unittest.TestCase):
    def test_a_runner_loads_none_of_the_callers_side(self):
        # zenthros, fan-out and the job clients were ~37 ms of every call's
        # start on a machine (95 ms of imports, 2026-12-05).
        modules = loaded("import zenthros.remote.runner")
        self.assertIn("zenthros.remote.runner", modules)
        for module in ("zenthros.fanout", "zenthros.jobs.http", "zenthros.jobs.client", "zenthros.jobs.spec",
                       "zenthros.remote.call", "zenthros.machines"):
            self.assertNotIn(module, modules)

    def test_import_zenthros_loads_its_errors_only(self):
        # ~80 ms of every script and command that imported it.
        self.assertEqual(loaded("import zenthros"), {"zenthros", "zenthros.errors"})

    def test_a_name_is_what_its_module_defines_not_the_module(self):
        # zenthros.report came back as zenthros.core.report, the module of
        # the same name: a job's zenthros.report({...}) raised TypeError.
        import importlib

        from zenthros.core import preemption
        from zenthros.core.report import report

        fresh = importlib.reload(zenthros)
        self.assertIs(fresh.report, report)
        self.assertIs(fresh.preemption, preemption)

    def test_every_name_a_package_lists_is_there(self):
        from zenthros import jobs, remote

        for package in (zenthros, remote, jobs):
            for name in package.__all__:
                self.assertIsNotNone(getattr(package, name), f"{package.__name__}.{name}")


class ThreadsLeft(unittest.TestCase):
    def test_a_thread_left_running_is_said_with_its_name_and_how_to_stop_it(self):
        # The process does not end while it runs, nor the job: the machine
        # stays busy, and nothing said so.
        said = run_python("""
            import sys, threading
            from zenthros.remote import runner
            stop = threading.Event()
            threading.Thread(target=stop.wait, name="mandar_metricas").start()
            threading.Thread(target=stop.wait, name="a_daemon", daemon=True).start()
            runner.say_threads_left("entrenar-a1b2", sys.stdout, grace=0.1)
            stop.set()
        """)
        self.assertEqual(said.strip(), "zenthros: your function returned, but it left 1 thread running (mandar_metricas); "
                                       "the machine stays busy. To stop it: zenthros cancel entrenar-a1b2")

    def test_threads_that_end_within_the_grace_say_nothing(self):
        said = run_python("""
            import sys, threading, time
            from zenthros.remote import runner
            threading.Thread(target=time.sleep, args=(0.2,), name="flush").start()
            runner.say_threads_left("entrenar-a1b2", sys.stdout, grace=5)
        """)
        self.assertEqual(said, "")

    def test_the_runner_says_it_with_the_calls_job(self):
        for uri in ("s3://b/calls/entrenar-a1b2/call-0123456789abcdef.pkl",
                    "inline://job/entrenar-a1b2/call-0123456789abcdef.pkl"):
            with mock.patch.object(runner, "ensure_runner"), mock.patch.object(runner, "execute", return_value=0), \
                    mock.patch.object(runner, "say_threads_left") as said:
                self.assertEqual(runner.main(["exec", uri]), 0)
            said.assert_called_once_with("entrenar-a1b2", sys.stderr)


if __name__ == "__main__":
    unittest.main()
