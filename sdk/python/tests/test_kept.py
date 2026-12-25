# SPDX-License-Identifier: Apache-2.0

"""@zenthros.cloud on a class, as a machine that keeps classes loaded runs it:
each call a job in a process of its own, and the class in one that stays.

Keeper stands for the agent (procagent's KeepClass, which its own tests hold);
the runner and the process it hands its call to are the real ones."""

import importlib
import os
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import uuid
from pathlib import Path
from unittest import mock

import zenthros
from zenthros import errors, remote, upload
from zenthros.core.storage import CARRIED_FOLDER, FileBlobStore
from zenthros.remote import bundle, classes, kept
from zenthros.remote.callformat import RUNNER_PACKAGES_ENV, RUNNER_PYTHON_ENV, RUNNER_SITE_ENV

from support import machine_side
from test_remote_machine import STORE, SubprocessClient

PAINTER = '''
import asyncio
import os
import signal
import time

import zenthros
import {helper}

MODEL = {model!r}


@zenthros.cloud(idle={idle!r})
class Painter:
    def __init__(self, which="flux"):
        if which == "broken":
            raise ValueError("no such model")
        self.which, self.model, self.calls = which, MODEL, 0
        self.settings = open("settings.txt").read()

    def paint(self, text):
        self.calls += 1
        return {{"pid": os.getpid(), "calls": self.calls, "text": text, "which": self.which, "model": self.model,
                "settings": self.settings, "helped": {helper}.helped(), "color": os.environ.get("COLOR")}}

    def fails(self):
        raise KeyError("a bad call")

    def dies(self):
        os.kill(os.getpid(), signal.SIGKILL)

    def slow(self):
        time.sleep(60)

    async def turn(self):
        self.loop = getattr(self, "loop", None) or asyncio.get_running_loop()
        return self.loop is asyncio.get_running_loop()
{more}
'''


class Keeper:
    """The agent's part: one process per class, started from what the job says
    in a folder and a session of its own, and ended when a job found it gone."""

    def __init__(self):
        self.root = tempfile.mkdtemp(prefix="zk")
        self.running, self.asked, self.lock = None, 0, threading.Lock()
        # A file in the way of each process, by its name.
        self.found = ""

    def __call__(self, body):
        with self.lock:
            if self.running and self.running[0].poll() is None and self.running[1] != body["gone"]:
                return self.running[1]
            self.end()
            self.asked += 1
            folder = os.path.join(self.root, str(self.asked))
            os.mkdir(folder)
            if self.found:
                Path(folder, self.found).write_text("")
            process = subprocess.Popen(body["command"], env={**body["env"], "ZENTHROS_PROCAGENT_JOB_DIR": folder}, cwd=folder,
                                       start_new_session=True)
            self.running = process, os.path.join(folder, "s")
            while not os.path.exists(self.running[1]):
                if process.poll() is not None:
                    raise AssertionError("the process that keeps the class ended as it started")
                time.sleep(0.01)
            return self.running[1]

    def end(self):
        if self.running:
            if self.running[0].poll() is None:
                os.killpg(self.running[0].pid, signal.SIGKILL)
            self.running[0].wait()

    def close(self):
        import shutil

        self.end()
        shutil.rmtree(self.root)



class WhatInitOpened(unittest.TestCase):
    """kept._Opened: the project's files and folders a class's __init__ read."""

    def test_a_package_it_listed_is_not_listed_again_to_say_so(self):
        with tempfile.TemporaryDirectory() as root:
            for name in ("nets/unet.py", "data/a.txt"):
                Path(root, name).parent.mkdir()
                Path(root, name).write_text("")
            opened, said = kept._Opened([root]), []
            for folder in ("nets", "data"):
                os.listdir(Path(root, folder))
            Path(root, "nets/unet.py").read_text()
            reading = threading.Thread(target=lambda: said.append(opened.names({})), daemon=True)
            reading.start()
            reading.join(5)
            self.assertEqual(said, [{"nets/unet.py", "data"}], "or it never ended")


class Project:
    """A folder with the class in a module of its own, that a test edits as a
    person does between two runs of their program."""

    def __init__(self, root):
        self.root, tag = root, uuid.uuid4().hex[:8]
        self.module, self.helper, self.package = f"zk_painter_{tag}", f"zk_helper_{tag}", f"zk_package_{tag}"
        self.write("settings.txt", "low")
        self.write(f"{self.helper}.py", "def helped():\n    return 1\n")

    def write(self, name, text):
        Path(self.root, name).write_text(text)

    def painter(self, model="v1", more="", idle="60s"):
        self.write(f"{self.module}.py", PAINTER.format(helper=self.helper, model=model, more=more, idle=idle))
        self.forget()
        return importlib.import_module(self.module).Painter

    def forget(self):
        for name in (self.module, self.helper):
            sys.modules.pop(name, None)
        importlib.invalidate_caches()


@machine_side
class KeptClass(unittest.TestCase):
    keeps = True

    def setUp(self):
        project, root = tempfile.TemporaryDirectory(), tempfile.TemporaryDirectory()
        self.addCleanup(project.cleanup)
        self.addCleanup(root.cleanup)
        self.addCleanup(os.chdir, os.getcwd())
        self.addCleanup(sys.path.remove, project.name)
        # A file edited twice in a second keeps its .pyc otherwise.
        self.addCleanup(setattr, sys, "dont_write_bytecode", sys.dont_write_bytecode)
        sys.dont_write_bytecode = True
        sys.path.insert(0, project.name)
        os.chdir(project.name)
        self.project = Project(project.name)
        self.addCleanup(self.project.forget)
        self.keeper = Keeper()
        self.addCleanup(self.keeper.close)
        self.store = root.name
        self.client = SubprocessClient(root.name, self.keeper if self.keeps else None)
        configured = remote.configure(store=STORE, client=self.client, blob_store=FileBlobStore(root=root.name), on="demo-ml")
        configured.__enter__()
        self.addCleanup(configured.__exit__, None, None, None)

    def call(self, function, *args, **options):
        """The value, or what it raised, and what its job's log says."""
        before = len(self.client.outputs)
        try:
            value = function.submit(*args, **options).result(stream_logs=False)
        except errors.ZenthrosError as err:
            value = err
        return value, "".join(self.client.outputs[before:])

    def test_the_next_call_finds_it_loaded_from_another_program_too(self):
        painter = self.project.painter()()
        first, log = self.call(painter.paint, "a cat")
        self.assertIn("Painter loaded in", log)
        self.assertEqual((first["text"], first["calls"]), ("a cat", 1))
        second, log = self.call(painter.paint, "a dog")
        self.assertNotIn("loaded in", log)
        self.assertEqual((second["pid"], second["calls"]), (first["pid"], 2))

    def test_a_server_it_started_lives_past_the_call_that_started_it_and_each_log_says_what_it_did(self):
        server = "while read line; do echo served $line; done"
        painter = self.project.painter(more=f"""
    def ask(self, text):
        import subprocess
        if not hasattr(self, "server"):
            self.server = subprocess.Popen(["sh", "-c", {server!r}], stdin=subprocess.PIPE, text=True)
        print("asked", text, flush=True)
        self.server.stdin.write(text + "\\n")
        self.server.stdin.flush()
        time.sleep(0.5)
        return self.server.poll()
""")()
        for text in ("one", "two", "three"):
            value, log = self.call(painter.ask, text)
            self.assertIsNone(value, log)
            self.assertEqual([line for line in log.splitlines() if line.split()[0] in ("asked", "served")],
                             [f"asked {text}", f"served {text}"])

    def test_what_a_call_writes_is_on_its_log_as_it_runs(self):
        read, write = os.pipe()
        self.addCleanup(os.close, read)
        with mock.patch.object(kept, "FOLLOW_SECONDS", 0.01), mock.patch.object(kept.runner, "on_its_log", lambda c: os.write(write, c)):
            ours, theirs = kept.socket.socketpair()
            with ours, theirs, tempfile.TemporaryFile() as output:
                followed = []
                call = threading.Thread(target=lambda: followed.append(kept._followed(ours, ours.makefile("rb", buffering=0))))
                call.start()
                kept.socket.send_fds(theirs, [b"\0"], [output.fileno()])
                for line in (b"first\n", b"second\n"):
                    os.write(output.fileno(), line)
                    self.assertEqual(os.read(read, 100), line)
                os.write(output.fileno(), b"last\n")
                theirs.sendall(b"0\n")
                call.join()
        os.close(write)
        self.assertEqual((followed, os.read(read, 100)), ([b"0\n"], b"last\n"))

    def test_its_async_functions_share_a_loop(self):
        # A library's client is of use only in the loop it was made in.
        painter = self.project.painter()()
        for _ in range(2):
            value, log = self.call(painter.turn)
            self.assertIs(value, True, log)

    def test_a_variable_of_the_program_named_as_an_attribute_loads_nothing_again(self):
        painter = self.project.painter()()
        module = sys.modules[self.project.module]
        for module.calls in (1, 2):  # self.calls is not this one
            value, log = self.call(painter.paint, "a cat")
            self.assertEqual(value["calls"], module.calls, log)

    def test_with_no_bucket_a_call_leaves_nothing_in_the_project(self):
        painter = self.project.painter()()
        with remote.configure(store=None, blob_store=None):
            for calls in (1, 2):
                value, log = self.call(painter.paint, "a cat")
                self.assertEqual(value["calls"], calls, log)
                self.assertNotIn(CARRIED_FOLDER, log)

    def test_a_function_added_or_changed_loads_nothing_again(self):
        first, _ = self.call(self.project.painter()().paint, "a cat")
        painter = self.project.painter(more="\n    def retouch(self):\n        return os.getpid(), self.calls\n")
        value, log = self.call(painter().retouch)
        self.assertEqual(value, (first["pid"], 1))
        self.assertIn("took its new code", log)

    def test_it_loads_again_when_what_it_loaded_would_be_another_and_says_why(self):
        self.call(self.project.painter()().paint, 1)
        changed, log = self.call(self.project.painter()("sdxl").paint, 1)
        self.assertEqual((changed["which"], changed["calls"]), ("sdxl", 1))
        self.assertIn("Painter loads again: its __init__, what that uses, or its arguments changed", log)

        changed, log = self.call(self.project.painter(model="v2")("sdxl").paint, 1)
        self.assertEqual((changed["model"], changed["calls"]), ("v2", 1), log)

        self.project.write("settings.txt", "high")
        changed, log = self.call(self.project.painter(model="v2")("sdxl").paint, 1)
        self.assertEqual((changed["settings"], changed["calls"]), ("high", 1))
        self.assertIn("settings.txt changed", log)

        self.project.write(f"{self.project.helper}.py", "def helped():\n    return 2\n")
        changed, log = self.call(self.project.painter(model="v2")("sdxl").paint, 1)
        self.assertEqual((changed["helped"], changed["calls"]), (2, 1))
        self.assertIn(f"{self.project.helper}.py changed", log)

        changed, log = self.call(self.project.painter(model="v2")("sdxl").paint, 1, env={"COLOR": "red"})
        self.assertEqual((changed["color"], changed["calls"]), ("red", 1))
        self.assertIn("its variables or secrets changed", log)

        secret = Path(self.keeper.root, "secret")
        for value in ("one", "two"):  # as an agent writes the file
            secret.write_text(value)
            changed, log = self.call(self.project.painter(model="v2")("sdxl").paint, 1, env={"COLOR": "red"},
                                     secrets={str(secret): zenthros.Secret.workspace("model-key")})
            self.assertEqual(changed["calls"], 1)
            self.assertIn("its variables or secrets changed", log)

        self.project.write("notes.txt", "a file it never read")
        kept, log = self.call(self.project.painter(model="v2")("sdxl").paint, 1, env={"COLOR": "red"},
                              secrets={str(secret): zenthros.Secret.workspace("model-key")})
        self.assertEqual(kept["calls"], 2, log)

    def test_another_machine_s_shape_loads_it_there(self):
        """The object of one image, or of one GPU, answered a call that asked
        for another."""
        painter = self.project.painter()
        self.call(painter().paint, 1)
        for options in ({"image": "python:3.13"}, {"image": "python:3.13", "gpu": 1}, {"image": "python:3.13", "gpu": 1, "memory": "2Gi"}):
            changed, log = self.call(painter.with_options(**options)().paint, 1)
            self.assertIsInstance(changed, dict, changed)
            self.assertEqual(changed["calls"], 1, log)
            self.assertIn("its image=, gpu=, cpu= or memory= changed", log)

    def test_the_process_that_keeps_it_is_not_started_with_a_secret(self):
        """What starts it is on the machine's disk and in its list of
        processes; the job's secrets come with each call."""
        painter = self.project.painter(more="\n    def key(self):\n        return os.environ['MODEL_KEY']\n")()
        with mock.patch.object(self.client, "keeper", wraps=self.keeper) as started:
            value, log = self.call(painter.key, env={"MODEL_KEY": "sk-very-secret"})
        self.assertEqual(value, "sk-very-secret", log)
        self.assertNotIn("sk-very-secret", str(started.call_args))

    def test_the_process_that_keeps_it_finds_the_runners_packages_where_the_machine_put_them(self):
        """In a bare image they are in no Python of its own: the call itself is
        read with one of them."""
        prepared = Path(self.keeper.root, "site")
        prepared.mkdir()
        Path(prepared, "zk_prepared.py").write_text("")
        self.client.agent_env = {RUNNER_PACKAGES_ENV: "zk_prepared", RUNNER_PYTHON_ENV: bundle.python_version(),
                                 RUNNER_SITE_ENV: str(prepared)}
        painter = self.project.painter(more="\n    def prepared(self):\n        import zk_prepared\n        return zk_prepared.__file__\n")()
        value, log = self.call(painter.prepared)
        self.assertEqual(value, str(prepared / "zk_prepared.py"), log)

    def test_a_process_that_cannot_take_a_call_says_why_and_is_not_started_again(self):
        """Each would end the same: it was started 100 times, and the call
        said only that."""
        self.keeper.found = "project"  # where it puts the project's code
        failed, log = self.call(self.project.painter()().paint, "a cat")
        self.assertIn("FileExistsError", str(failed), log)
        self.assertEqual(self.keeper.asked, 1)

    def test_a_file_secret_of_a_machine_with_no_container_counts_by_what_it_holds(self):
        """There it is under $ZENTHROS_SECRETS_DIR, not at the path it is named by."""
        folder = Path(self.keeper.root, "secrets")
        folder.mkdir()
        named = {"variables": [f"{kept.SECRETS_FOLDER}/hf/token"], "load": "", "sdk": "", "place": ""}
        with mock.patch.dict(os.environ, {kept.SECRETS_ENV: str(folder)}):
            seen = []
            Path(folder, "hf").mkdir()
            for value in ("one", "two", "two"):
                Path(folder, "hf", "token").write_text(value)
                seen.append(kept._version(named)["variables"])
        self.assertEqual([seen[0] == seen[1], seen[1] == seen[2]], [False, True])

    def package(self):
        """A package of the project, with a file its module reads beside it."""
        Path(self.project.root, self.project.package).mkdir()
        self.project.write(f"{self.project.package}/__init__.py", "")
        self.project.write(f"{self.project.package}/model.py", "import os\ndef here():\n"
                           "    return open(os.path.join(os.path.dirname(__file__), 'beside.txt')).read()\n")
        self.project.write(f"{self.project.package}/beside.txt", "beside it")
        self.project.write(f"{self.project.package}/other.py", "def other(text):\n    return 'other ' + text\n")

    def test_the_project_is_in_one_place_for_every_call(self):
        """Each call unpacked it anew, and the modules of the one before
        looked for their files, and their package's other modules, in a folder
        that had gone."""
        self.package()
        painter = self.project.painter(more=f"""
    def beside(self):
        import {self.project.package}.model as model
        return model.here()

    def other(self, text):
        from {self.project.package}.other import other
        return other(text)
""")()
        for function, args, want in ((painter.beside, (), "beside it"), (painter.other, ("x",), "other x"), (painter.beside, (), "beside it")):
            value, log = self.call(function, *args)
            self.assertEqual(value, want, log)
        self.assertEqual(self.keeper.asked, 1)

    def test_a_type_of_the_program_is_the_one_the_object_knows(self):
        """An enum sent by a second program was another type there, equal to
        none; and one given to __init__ loaded the class again."""
        more = """
    def fast(self, mode):
        return [mode is Mode.FAST, isinstance(mode, Mode), self.which is Mode.FAST]


import enum


class Mode(enum.Enum):
    FAST = 1
"""
        for _ in range(2):
            painter = self.project.painter(more=more)
            mode = sys.modules[self.project.module].Mode
            value, log = self.call(painter(mode.FAST).fast, mode.FAST)
            self.assertEqual(value, [True, True, True], log)
        self.assertEqual(self.keeper.asked, 1)

    def test_a_class_with_a_base_of_the_project_loads_once(self):
        """super() made every method part of what __init__ uses."""
        def painter(more=""):
            self.project.write(f"{self.project.module}.py", f"""
import zenthros


class Base:
    def __init__(self):
        self.x = 1


@zenthros.cloud(idle="60s")
class Painter(Base):
    def __init__(self):
        super().__init__()

    def one(self):
        return self.x
{more}""")
            self.project.forget()
            return importlib.import_module(self.project.module).Painter()

        self.assertEqual(self.call(painter().one)[0], 1)
        value, log = self.call(painter("\n    def two(self):\n        return 2\n").two)
        self.assertEqual(value, 2, log)
        self.assertEqual(self.keeper.asked, 1, log)

    def test_a_file_its_init_would_have_found_loads_it_again(self):
        Path(self.project.root, "prompts").mkdir()
        self.project.write("prompts/a.txt", "a")
        more = "\n    def found(self):\n        return self.names\n"
        init = "self.settings = open(\"settings.txt\").read()"
        with mock.patch(f"{__name__}.PAINTER", PAINTER.replace(init, "self.names = sorted(os.listdir('prompts'))")):
            self.assertEqual(self.call(self.project.painter(more=more)().found)[0], ["a.txt"])
            self.project.write("prompts/b.txt", "b")
            value, log = self.call(self.project.painter(more=more)().found)
        self.assertEqual(value, ["a.txt", "b.txt"])
        self.assertIn("prompts changed", log)

    def test_a_call_cancelled_in_the_queue_leaves_it_loaded(self):
        painter = self.project.painter(more="\n    def nap(self, seconds):\n        time.sleep(seconds)\n")()
        first, _ = self.call(painter.paint, 1)
        runners = []

        def run(command, *, timeout, capture_output, **kwargs):  # noqa: ARG001
            with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, **kwargs) as process:
                runners.append(process)
                out, err = process.communicate(timeout=timeout)
            return mock.Mock(stdout=out, stderr=err, returncode=process.returncode)

        with mock.patch("test_remote_machine.subprocess", mock.Mock(run=run)):
            calls = [threading.Thread(target=self.call, args=(painter.nap, 3)), threading.Thread(target=self.call, args=(painter.nap, 0))]
            for number, call in enumerate(calls, start=1):
                call.start()
                while len(runners) < number:
                    time.sleep(0.01)
                time.sleep(1.2)  # its runner is in the queue
            runners[1].kill()
            for call in calls:
                call.join(30)
        again, log = self.call(painter.paint, 1)
        self.assertEqual((again["pid"], again["calls"]), (first["pid"], 2), log)

    def test_a_function_that_raises_leaves_it_loaded_and_shows_only_its_own_lines(self):
        painter = self.project.painter()()
        first, _ = self.call(painter.paint, 1)
        failed, log = self.call(painter.fails)
        self.assertIsInstance(failed, zenthros.RemoteError)
        self.assertIn("a bad call", str(failed))
        self.assertNotIn("kept.py", str(failed) + log)
        again, _ = self.call(painter.paint, 1)
        self.assertEqual((again["pid"], again["calls"]), (first["pid"], 2))

    def test_an_init_that_raises_is_the_callers_and_nothing_stays(self):
        painter = self.project.painter()
        failed, log = self.call(painter("broken").paint, 1)
        self.assertIn("no such model", str(failed))
        self.assertNotIn("kept.py", str(failed) + log)
        self.keeper.running[0].wait(timeout=10)

    def test_one_that_dies_in_a_call_fails_that_call_and_the_next_loads_it(self):
        painter = self.project.painter()()
        failed, log = self.call(painter.dies)
        self.assertIsInstance(failed, zenthros.RemoteError)
        self.assertIn("ended in this call: the next one loads it again", log)
        again, log = self.call(painter.paint, 1)
        self.assertEqual(again["calls"], 1)
        self.assertIn("loaded in", log)

    def test_a_call_whose_runner_goes_ends_with_it(self):
        """A job cancelled or out of time: Python cannot stop the function
        midway, and it would hold the machine."""
        painter = self.project.painter()()
        self.call(painter.paint, 1)
        call, runners = painter.slow.submit(), []
        real = subprocess.run

        def run(command, **kwargs):
            with mock.patch("subprocess.run", real):
                process = subprocess.Popen(command, cwd=kwargs["cwd"], env=kwargs["env"], stdout=subprocess.PIPE,
                                           stderr=subprocess.STDOUT, text=True)
                runners.append(process)
                for line in process.stdout:
                    if "already loaded" in line:
                        break
                process.kill()
                process.stdout.close()
                return mock.Mock(stdout="", stderr="", returncode=process.wait())

        with mock.patch("subprocess.run", run), self.assertRaises(zenthros.RemoteError):
            call.result(stream_logs=False)
        self.keeper.running[0].wait(timeout=10)

    def test_it_ends_when_no_call_comes_for_its_idle(self):
        self.call(self.project.painter(idle="1s")().paint, 1)
        self.keeper.running[0].wait(timeout=10)

    def test_calls_at_once_take_turns_and_two_versions_replace_each_other(self):
        """This computer runs several jobs at once. A call in the queue of a
        process that ends for another version of the class goes to the next."""
        painter = self.project.painter()
        done, threads = {}, []
        for number in range(6):
            which = ("flux", "sdxl")[number % 2]
            call = painter(which).paint.submit(number)

            def finish(number=number, call=call):
                done[number] = call.result(stream_logs=False)

            threads.append(threading.Thread(target=finish))
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(60)
        self.assertEqual({n: (v["text"], v["which"]) for n, v in done.items()},
                         {n: (n, ("flux", "sdxl")[n % 2]) for n in range(6)})

    def test_a_map_and_a_rerun_go_to_the_one_loaded(self):
        painter = self.project.painter()()
        first, _ = self.call(painter.paint, 0)
        values = painter.paint.map([1, 2, 3]).result(stream_logs=False)
        self.assertEqual([(v["text"], v["pid"]) for v in values], [(n, first["pid"]) for n in (1, 2, 3)])
        call = painter.paint.submit("again")
        call.result(stream_logs=False)
        again = call.rerun().result(stream_logs=False)
        self.assertEqual((again["text"], again["pid"], again["calls"]), ("again", first["pid"], 6))

    def test_what_init_takes_is_sent_once_however_many_calls_there_are(self):
        """The object loaded there has it: each call sent it all again."""
        painter = self.project.painter()(os.urandom(4 * upload.KEEP_FROM))
        self.assertIs(self.call(painter.turn)[0], True)
        held = self.stored()
        for _ in range(3):
            self.assertIn("Painter was already loaded", self.call(painter.turn)[1])
        call = painter.turn.submit()
        self.assertEqual((call.result(stream_logs=False), call.rerun().result(stream_logs=False)), (True, True))
        self.assertEqual(self.keeper.asked, 1)
        self.assertLess(self.stored() - held, upload.KEEP_FROM // 4)

    def stored(self):
        """How many bytes the store holds."""
        return sum(path.stat().st_size for path in Path(self.store).rglob("*") if path.is_file())

    def test_a_large_argument_and_a_pipelines_step_reach_it_too(self):
        """A large argument goes to the store apart, by its digest."""
        painter = self.project.painter()()
        large = os.urandom(upload.KEEP_FROM + 1)
        first, log = self.call(painter.paint, large)
        self.assertEqual(first["text"], large, log)
        pipeline = zenthros.Pipeline([("paint", painter.paint)], name="p")
        for calls in (2, 3):  # with cache= too: it always runs
            run = pipeline.run("a cat", cache=True)
            painted = run.result()
            self.assertEqual((painted["text"], painted["pid"], painted["calls"]), ("a cat", first["pid"], calls))
            self.assertEqual(run["paint"].why, "a class's function always runs")
        self.assertEqual(pipeline.plan("a cat", cache=True).steps[0].reason, "a class's function always runs")


class NotKept(KeptClass):
    """A machine that keeps none (a Kubernetes cluster's pod): each call loads
    the class in its own process, and says so."""

    keeps = False

    def test_each_call_loads_it(self):
        painter = self.project.painter()()
        for text in ("a cat", "a dog"):
            value, log = self.call(painter.paint, text)
            self.assertEqual((value["text"], value["calls"]), (text, 1))
            self.assertIn("zenthros: Painter loads for this call alone: this machine keeps no class loaded", log)

    def test_what_its_init_was_sent_goes_with_the_call(self):
        with open("weights", "wb") as weights:
            weights.write(b"w" * 1000)
        painter = self.project.painter().with_options(upload=True)
        value, log = self.call(painter("weights").paint, 1)
        self.assertTrue(value["which"].endswith("weights"), log)
        self.assertEqual([name for name in self.client.leftovers[-1] if "zenthros-input" in name], [])

    def test_a_function_that_raises_shows_only_its_own_lines(self):
        failed, log = self.call(self.project.painter()().fails)
        self.assertIn("a bad call", str(failed))
        self.assertNotIn("kept.py", str(failed) + log)


for _name in dir(KeptClass):  # NotKept shares its setUp, not its tests
    if _name.startswith("test_"):
        setattr(NotKept, _name, None)


class Counter:
    made = 0

    def __init__(self, start=0):
        type(self).made += 1
        self.count = start

    def add(self, n, *, times=1):
        """Add n."""
        self.count += n * times
        return self.count


class ClassHere(unittest.TestCase):
    """The caller's side, with nothing sent."""

    def setUp(self):
        Counter.made = 0
        self.Counter = zenthros.cloud(Counter)

    def test_without_remote_it_runs_here_in_one_object_made_at_the_first_call(self):
        counter = self.Counter(10)
        self.assertEqual(Counter.made, 0)
        self.assertEqual([counter.add(1), counter.add(2, times=2)], [11, 15])
        self.assertEqual((Counter.made, counter.count), (1, 15))

    def test_what_init_puts_in_self_is_not_here_before_that(self):
        with self.assertRaisesRegex(AttributeError, "on the machine: return it from a function"):
            _ = self.Counter().count

    def test_a_class_may_extend_it_and_other_options_make_a_copy(self):
        class Double(self.Counter):
            def add(self, n):
                return super().add(2 * n)

        self.assertEqual(Double(1).add(2), 5)
        other = self.Counter.with_options(on="gpu-box", idle="1h")
        self.assertEqual((other.options, other.idle, other.cls), ({"on": "gpu-box"}, "1h", Counter))
        self.assertEqual((self.Counter.options, self.Counter.idle), ({}, classes.IDLE))

    def test_what_does_not_apply_is_refused_before_anything_is_sent(self):
        counter = self.Counter()
        for how in ({}, {"dry_run": True}):
            with self.assertRaisesRegex(errors.ValidationError, "cache= is a function's"):
                counter.add.remote(1, cache=True, on="demo", **how)
        with self.assertRaisesRegex(errors.ValidationError, "cache= is a function's"):
            zenthros.cloud(cache=True)(Counter)
        with self.assertRaisesRegex(errors.ValidationError, "stays loaded between calls"):
            counter.add.serve(on="demo")
        with self.assertRaisesRegex(errors.ValidationError, "is a function"):
            zenthros.cloud(idle="1m")(len)
        with self.assertRaises(errors.ValidationError):
            zenthros.cloud(idle="soon")(Counter)
        with self.assertRaisesRegex(errors.ValidationError, "gpux"):
            zenthros.cloud(gpux=1)(Counter)


class FirstProcessTest(unittest.TestCase):
    """In a container of its own (a VM's job with an image), the runner and the
    class's process are each the container's first: the kernel ignores the
    SIGKILL such a one sends itself, and it went on past its end, the runner
    loading the class and running the call a second time."""

    def ends(self, what, code):
        # Its group's number is 1, and kill(-1) is every process but itself: alone, there is none.
        with mock.patch("os.kill"), mock.patch("os.killpg", side_effect=ProcessLookupError), \
                mock.patch("os._exit", side_effect=SystemExit) as left:
            self.assertRaises(SystemExit, what)
        left.assert_called_once_with(code)

    def test_a_call_whose_class_went_ends_there(self):
        self.ends(lambda: kept._ended(b"", "Painter"), 137)

    def test_the_class_s_process_ends(self):
        self.ends(kept._end, 0)


if __name__ == "__main__":
    unittest.main()
