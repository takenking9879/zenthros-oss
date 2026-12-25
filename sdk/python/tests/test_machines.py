#!/usr/bin/env python3

# SPDX-License-Identifier: Apache-2.0

"""zenthros.create / zenthros.delete and where .remote(on=) runs.

Pinned: create returns a machine only once it is ready, and one that never
gets there is undone; a name the Workspace already has is that machine,
not a second one; delete retires before it removes; a machine made for one
call goes after its result is collected, unless keep=True.
"""
import io
import json
import os
import threading
import time
import unittest
import urllib.parse
from unittest import mock

from zenthros import errors, local, machines
from zenthros.jobs import http as jobs_http
from zenthros.jobs.http import HTTPJobClient

from support import FakeAPI
from test_local import JOIN, PRIVATE, FakeDocker

NAMED_JOIN = {**JOIN, "name": "mi-pc"}
MI_PC = {**PRIVATE, "name": "mi-pc", "host": {"cpu": 4, "memoryBytes": 8 << 30}}


class Env(unittest.TestCase):
    def setUp(self):
        self.api = FakeAPI()
        self.addCleanup(self.api.close)
        clean = {k: v for k, v in os.environ.items() if not k.startswith("ZENTHROS_")}
        patcher = mock.patch.dict(os.environ, {**clean, "ZENTHROS_CONFIG": os.devnull + ".none",
                                               "ZENTHROS_SERVER": self.api.url, "ZENTHROS_TOKEN": "bob-token",
                                               "ZENTHROS_WORKSPACE": "risk"}, clear=True)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.events = []
        self.docker = FakeDocker(self.events)
        for module in (local, machines):
            patcher = mock.patch.object(module, "_docker", self.docker)
            patcher.start()
            self.addCleanup(patcher.stop)
        for module in (local, machines):
            patcher = mock.patch.object(module, "_sleep", lambda s: None)
            patcher.start()
            self.addCleanup(patcher.stop)
        self.api.routes[("POST", "/v1/workspaces/risk/backends")] = (201, NAMED_JOIN)
        self.api.routes[("DELETE", "/v1/workspaces/risk/backends/ct-1")] = (200, {"backendId": "ct-1", "accessRemoved": True})
        self.api.routes[("GET", "/v1/workspaces/risk/jobs")] = (200, {"items": []})
        self.listed = [[]]

        def backends(_body):
            listed = self.listed.pop(0) if len(self.listed) > 1 else self.listed[0]
            # As the hub answers: a machine not connected now only when
            # asked for (?offline=true), and that answer says it holds them.
            if self.api.requests[-1]["path"].endswith("?offline=true"):
                return 200, {"backends": listed, "includesOffline": True}
            return 200, {"backends": [b for b in listed if not b.get("offline")]}

        self.api.routes[("GET", "/v1/workspaces/risk/backends")] = backends
        original = HTTPJobClient._call

        def recorded(client, method, path, body=None, query=None, *args, **kwargs):
            self.events.append(f"api {method} {path}" + (f"?{urllib.parse.urlencode(query)}" if query else ""))
            return original(client, method, path, body, query, *args, **kwargs)
        patcher = mock.patch.object(HTTPJobClient, "_call", recorded)
        patcher.start()
        self.addCleanup(patcher.stop)
        # The image is there: no build.
        self.docker.answers = {}

    def docker_args(self):
        return [args for args, _ in self.docker.calls]


class CreateLocalTest(Env):
    def test_local_is_a_named_container_with_the_limits_asked_returned_once_ready(self):
        self.listed = [[], [], [MI_PC]]  # the name is free; then registering; then ready
        m = machines.create("local", name="mi-pc", cpus=4, memory="8Gi", image="img:1")
        self.assertEqual((m.name, m.id, m.target, m.container), ("mi-pc", "ct-1", "local", "zenthros-mi-pc"))
        run = next(args for args in self.docker_args() if args[0] == "run")
        flags = " ".join(run)
        for wanted in ("--cpus 4", "--memory 8g", "--memory-swap 8g", "--label zenthros.ai/name=mi-pc"):
            self.assertIn(wanted, flags)
        joined = [r for r in self.api.requests if r["method"] == "POST"]
        self.assertEqual(joined[0]["body"], b'{"name": "mi-pc"}')
        # Ready before it is returned: the last thing asked is the list that said so.
        self.assertEqual(self.events[-1], "api GET /backends")

    def test_a_name_the_workspace_has_is_that_machine(self):
        self.listed = [[MI_PC]]
        m = machines.create("local", name="mi-pc", cpus=4, memory="8Gi")
        self.assertEqual((m.name, m.id), ("mi-pc", "ct-1"))
        self.assertEqual(self.docker.calls, [], "a second machine was made")
        self.assertFalse([r for r in self.api.requests if r["method"] == "POST"])

    def test_one_that_never_gets_ready_is_undone(self):
        self.listed = [[]]
        with mock.patch.object(machines, "READY_TIMEOUT", 0):
            with self.assertRaises(errors.WaitTimeout):
                machines.create("local", name="mi-pc", image="img:1")
        self.assertIn("api DELETE /backends/ct-1", self.events)
        self.assertEqual(self.docker_args()[-1], ["rm", "-f", "zenthros-mi-pc"])
        self.assertLess(self.events.index("api DELETE /backends/ct-1"), self.events.index("docker rm"),
                        "retired before its container went")

    def test_without_docker_it_says_so_before_asking_the_api(self):
        self.docker.fail["info"] = (1, "Cannot connect to the Docker daemon\n")
        with self.assertRaises(errors.ValidationError) as caught:
            machines.create("local", image="img:1")
        self.assertIn("Docker", str(caught.exception))
        self.assertFalse([r for r in self.api.requests if r["method"] == "POST"])

    def test_the_default_image_is_built_once_for_this_python(self):
        self.listed = [[], [], [MI_PC]]
        self.docker.fail["image"] = (1, "Error: No such image\n")
        machines.create("local", name="mi-pc")
        build = next((args, stdin) for args, stdin in self.docker.calls if args[0] == "build")
        tag = build[0][build[0].index("-t") + 1]
        self.assertTrue(tag.startswith(f"zenthros-python:{machines.python_minor()}-"), tag)
        self.assertIn(f"FROM python:{machines.python_minor()}-slim", build[1])
        self.assertIn("cloudpickle", build[1])
        run = next(args for args in self.docker_args() if args[0] == "run")
        self.assertEqual(run[-4], tag)

    def test_sizes_are_what_docker_reads(self):
        self.assertEqual([machines.docker_memory(m) for m in ("8Gi", "512Mi", "4g", 2, "1.5Gi")],
                         ["8g", "512m", "4g", "2g", "1536m"])
        with self.assertRaises(errors.ValidationError):
            machines.docker_memory("lots")


class DeleteTest(Env):
    def test_delete_retires_before_the_container_goes(self):
        self.listed = [[MI_PC]]
        self.docker.answers = {"ps": (0, "zenthros-mi-pc\n")}
        machines.delete("mi-pc")
        self.assertEqual([e for e in self.events if e in ("api DELETE /backends/ct-1", "docker rm")],
                         ["api DELETE /backends/ct-1", "docker rm"])
        self.assertEqual(self.docker_args()[-1], ["rm", "-f", "zenthros-mi-pc"])

    def test_a_machine_without_a_container_here_is_only_retired(self):
        self.listed = [[MI_PC]]
        self.docker.answers = {"ps": (0, "")}
        machines.delete("mi-pc")
        self.assertIn("api DELETE /backends/ct-1", self.events)
        self.assertNotIn("rm", [args[0] for args in self.docker_args()])

    def test_ports_go_to_the_container_and_the_machine_says_them(self):
        self.listed = [[], [], [MI_PC]]
        m = machines.create("local", name="mi-pc", image="img:1", ports=[8000])
        run = next(args for args in self.docker_args() if args[0] == "run")
        self.assertIn("127.0.0.1:8000:8000", run)
        self.assertEqual(m.ports, (8000,))

    def test_ports_it_cannot_publish_are_refused_before_anything_is_made(self):
        for bad in ([0], [70000], ["web"], [True], [9446], [9447], 8000):
            with self.assertRaises(errors.ValidationError, msg=bad):
                machines.create("local", name="mi-pc", image="img:1", ports=bad)
        self.assertEqual((self.docker.calls, [r for r in self.api.requests if r["method"] == "POST"]), ([], []))
        with self.assertRaises(errors.ValidationError) as caught:
            machines.create("aws-spot", ports=[8000])
        self.assertIn("ports= is only for create('local')", str(caught.exception))

    def test_an_image_for_a_template_is_refused_not_dropped(self):
        # A template's machines run its image: one asked here would be one
        # the machine never has.
        with self.assertRaisesRegex(errors.ValidationError, "image=.*zenthros.targets"):
            machines.create("aws-spot", image="img:1")
        self.assertEqual([r for r in self.api.requests if r["method"] == "POST"], [])

    def test_a_machine_there_already_must_publish_the_ports_asked(self):
        self.listed = [[MI_PC]]
        self.docker.answers["ps"] = (0, "ports=9000\n")
        with self.assertRaises(errors.ValidationError) as caught:
            machines.create("local", name="mi-pc", ports=[8000])
        self.assertIn("ports=[8000]", str(caught.exception))
        self.docker.answers["ps"] = (0, "ports=8000,9000\n")
        self.assertEqual(machines.create("local", name="mi-pc", ports=[8000]).id, "ct-1")

    def test_an_unknown_name_is_said_with_what_there_is(self):
        self.listed = [[MI_PC]]
        with self.assertRaises(LookupError) as caught:
            machines.delete("viejo")
        self.assertIn("mi-pc", str(caught.exception))

    def test_a_join_no_machine_used_yet_is_given_up_by_its_id(self):
        # It has tokens and no record, so no list shows it: the refusal of its
        # name gave this id, and the API retires it by that.
        self.listed = [[MI_PC]]
        self.api.routes[("DELETE", "/v1/workspaces/risk/backends/vm-5e48758e")] = (200, {"backendId": "vm-5e48758e", "tokensRevoked": 1})
        machines.delete("vm-5e48758e")
        self.assertEqual([r["method"] for r in self.api.requests if "vm-5e48758e" in r["path"]], ["DELETE"])


class PlaceTest(Env):
    def test_on_a_machine_or_its_name_is_that_backend(self):
        self.listed = [[MI_PC]]
        m = machines.Machine(name="mi-pc", id="ct-1", target="local")
        # mi-pc is a container: no cloud role of its own reads your bucket.
        self.assertEqual(machines.place(m, {}).options, {"backend": "ct-1", "no_role": True})
        self.assertEqual(machines.place("mi-pc", {}).options, {"backend": "ct-1", "no_role": True})
        self.assertEqual(machines.place("ct-1", {}).options, {"backend": "ct-1", "no_role": True})

    def test_on_a_pool_is_that_pool(self):
        self.listed = [[]]
        self.api.routes[("GET", "/v1/workspaces/risk/pools")] = (200, {"pools": [{"name": "gpu-pool"}]})
        self.assertEqual(machines.place("gpu-pool", {}).options, {"pool": "gpu-pool"})

    def test_on_local_is_the_local_client_and_makes_no_machine(self):
        """A call here needs no account: no join, no backend, no list of them."""
        with mock.patch.object(machines, "create") as create:
            placed = machines.place("local", {"cpu": 2, "memory": "4Gi", "image": "img:1"})
        create.assert_not_called()
        self.assertEqual(placed.name, machines.LOCAL)
        self.assertEqual(placed.options["client"].transport, "local")
        self.assertIsNone(placed.made)

    def test_a_service_on_a_container_here_that_does_not_publish_its_port_is_refused(self):
        self.listed = [[MI_PC]]
        self.docker.answers["ps"] = (0, "ports=\n")
        for on in ("mi-pc", machines.Machine(name="mi-pc", id="ct-1", target="local")):
            with self.assertRaises(errors.ValidationError, msg=on) as caught:
                machines.place(on, {}, ports=[8000])
            self.assertIn("create('local', name='mi-pc', ports=[8000])", str(caught.exception))
        self.assertIn("label=zenthros.ai/backend=ct-1", self.docker_args()[-1])
        self.docker.answers["ps"] = (0, "ports=8000\n")
        self.assertEqual(machines.place("mi-pc", {}, ports=[8000]).options, {"backend": "ct-1", "no_role": True})
        # A machine that is not a container here (a VM, a pod) is the
        # controller's to check.
        self.docker.answers["ps"] = (0, "")
        self.assertEqual(machines.place("mi-pc", {}, ports=[8000]).options, {"backend": "ct-1", "no_role": True})
        self.assertEqual(machines.place("mi-pc", {}).options, {"backend": "ct-1", "no_role": True})

    def test_nowhere_named_is_said_with_the_names_there_are(self):
        self.listed = [[MI_PC]]
        self.api.routes[("GET", "/v1/workspaces/risk/pools")] = (200, {"pools": [{"name": "gpu-pool"}]})
        with self.assertRaises(errors.ValidationError) as caught:
            machines.place("nowhere", {})
        for name in ("mi-pc", "gpu-pool", "local"):
            self.assertIn(name, str(caught.exception))


if __name__ == "__main__":
    unittest.main()


TEMPLATES = {"templates": [{"name": "aws-spot", "provider": "aws", "purchasingMode": "Spot", "instanceTypes": ["c6i.xlarge"],
                            "machineKind": "VM", "limit": 2, "used": 0, "toolchains": []}], "machines": []}


class TemplateTest(Env):
    def setUp(self):
        super().setUp()
        self.listed = [[]]
        self.machines = [TEMPLATES]

        def machines(_body):
            answer = self.machines.pop(0) if len(self.machines) > 1 else self.machines[0]
            return 200, answer

        self.api.routes[("GET", "/v1/workspaces/risk")] = (200, {"name": "risk"})
        self.api.routes[("GET", "/v1/workspaces/risk/machines")] = machines
        self.api.routes[("POST", "/v1/workspaces/risk/machines")] = (201, {"name": "gpu-1", "template": "aws-spot",
                                                                            "pool": "risk-gpu-1"})
        self.api.routes[("DELETE", "/v1/workspaces/risk/machines/gpu-1")] = (200, {"name": "gpu-1"})

    def mine(self, ready=0, allocated=0):
        return {**TEMPLATES, "machines": [{"name": "gpu-1", "template": "aws-spot", "pool": "risk-gpu-1",
                                           "ready": ready, "allocated": allocated}]}

    def test_a_template_makes_a_vm_returned_once_it_is_up(self):
        self.machines = [TEMPLATES, self.mine(), self.mine(ready=1)]
        m = machines.create("aws-spot", name="gpu-1")
        self.assertEqual((m.name, m.target, m.pool), ("gpu-1", "aws-spot", "risk-gpu-1"))
        posted = [r for r in self.api.requests if r["method"] == "POST"]
        self.assertEqual(posted[0]["body"], b'{"template": "aws-spot", "name": "gpu-1", "maxLifetime": "86400s"}')
        self.assertEqual(self.events[-1], "api GET /machines", "returned before it was up")
        self.assertEqual(self.docker.calls, [], "a VM needs no Docker here")

    def test_a_moment_the_api_is_away_while_a_machine_boots_is_waited_out(self):
        # The machine's boot is waited for: an API that answers 503 for a
        # moment (a rollout of zenthros-api) is not yet, not the machine
        # failing. Raised, the machine just made was deleted and the call
        # failed (final review of Ola J, G1).
        answers = [(200, TEMPLATES), (503, {"kind": "Status", "message": "rolling out", "reason": "ServiceUnavailable",
                                            "code": 503}), (200, self.mine(ready=1))]
        self.api.routes[("GET", "/v1/workspaces/risk/machines")] = (
            lambda _body: answers.pop(0) if len(answers) > 1 else answers[0])
        m = machines.create("aws-spot", name="gpu-1")
        self.assertEqual(m.name, "gpu-1")
        self.assertNotIn("api DELETE /machines/gpu-1", self.events)

    def test_idle_makes_a_machine_that_sleeps_returned_at_once(self):
        self.api.routes[("POST", "/v1/workspaces/risk/machines")] = (201, {"name": "gpu-1", "template": "aws-spot",
                                                                            "pool": "risk-gpu-1", "idle": "30m0s"})
        m = machines.create("aws-spot", name="gpu-1", idle="30m")
        self.assertEqual((m.name, m.pool, m.idle), ("gpu-1", "risk-gpu-1", "30m0s"))
        posted = [r for r in self.api.requests if r["method"] == "POST"]
        self.assertEqual(posted[0]["body"], b'{"template": "aws-spot", "name": "gpu-1", "idle": "30m"}')
        # Not waited for: it starts with its first call.
        self.assertEqual(self.events[-1], "api POST /machines")
        # A call goes to its pool, whose Reuse, then Create, starts it.
        self.machines = [{**TEMPLATES, "machines": [{"name": "gpu-1", "template": "aws-spot", "pool": "risk-gpu-1",
                                                      "idle": "30m0s"}]}]
        self.assertEqual(machines.place(m, {}).options, {"pool": "risk-gpu-1"})
        self.assertEqual(machines.create("aws-spot", name="gpu-1").idle, "30m0s")
        self.assertEqual(machines.create("aws-spot", name="gpu-1", idle=1800).idle, "30m0s")

    def test_a_machine_is_asked_as_a_gpu_at_a_price_for_what_it_moves(self):
        self.machines = [TEMPLATES, self.mine(ready=1)]
        machines.create("aws-spot", name="gpu-1", gpu="RTX 5090", max_usd_h=0.65, download_gb=59.2, max_lifetime=None)
        posted = [r for r in self.api.requests if r["method"] == "POST"]
        self.assertEqual(json.loads(posted[0]["body"]), {"template": "aws-spot", "name": "gpu-1", "gpu": "RTX 5090", "maxUsdH": 0.65,
                                                         "downloadGB": 60})
        for target, asked in (("local", "gpu"), ("k8s:lab", "max_usd_h")):
            with self.assertRaises(errors.ValidationError) as caught:
                machines.create(target, **{asked: "RTX 5090"})
            self.assertIn(f"{asked}=", str(caught.exception))

    def test_a_kept_machine_lives_a_day_unless_it_says_otherwise(self):
        self.api.routes[("POST", "/v1/workspaces/risk/machines")] = (201, {"name": "gpu-1", "template": "aws-spot", "pool": "risk-gpu-1"})
        self.api.routes[("GET", "/v1/workspaces/risk/machines")] = (lambda _body: (200, self.mine(ready=1)))

        def body(**kwargs):
            self.api.requests.clear()
            machines.create("aws-spot", name="gpu-2", **kwargs)
            return json.loads([r for r in self.api.requests if r["method"] == "POST"][0]["body"])

        self.assertEqual(body()["maxLifetime"], "86400s")
        self.assertEqual(body(max_lifetime="2h")["maxLifetime"], "7200s")
        self.assertEqual(body(max_lifetime="2d")["maxLifetime"], "172800s")
        self.assertNotIn("maxLifetime", body(max_lifetime=None))
        # One with idle ends by itself; a limit applies only if asked for.
        self.assertNotIn("maxLifetime", body(idle="30m"))
        self.assertEqual(body(idle="30m", max_lifetime="2h")["maxLifetime"], "7200s")

    def test_max_lifetime_where_it_applies(self):
        for bad in ("soon", 0):
            with self.assertRaises(errors.ValidationError, msg=bad) as caught:
                machines.create("aws-spot", max_lifetime=bad)
            self.assertIn("max_lifetime", str(caught.exception))
        with self.assertRaises(errors.ValidationError) as caught:
            machines.create("local", max_lifetime="2h")
        self.assertIn("template", str(caught.exception))
        self.assertFalse([r for r in self.api.requests if r["method"] == "POST"])

    def container_template(self, **extra):
        template = dict(TEMPLATES["templates"][0], machineKind="Container", cloudIdentity=False, **extra)
        self.machines = [{**TEMPLATES, "templates": [template]}]
        self.api.routes[("GET", "/v1/workspaces/risk/machines")] = (lambda _body: (200, self.machines[0]))
        self.api.routes[("POST", "/v1/workspaces/risk/machines")] = (201, {"name": "gpu-1", "template": "aws-spot", "pool": "risk-gpu-1"})

    def posted(self):
        return [json.loads(r["body"]) for r in self.api.requests if r["method"] == "POST"]

    def test_a_container_template_runs_an_image_on_a_machine_of_its_own(self):
        self.container_template()
        self.machines[0] = {**self.machines[0], "machines": [
            {"name": "gpu-1", "template": "aws-spot", "pool": "risk-gpu-1", "ready": 1}]}
        with mock.patch("zenthros.registry.anyone_can_read", return_value=True), \
                mock.patch("zenthros.registry.architectures", return_value=["amd64"]):
            placed = machines.place("aws-spot", {"image": "docker.io/me/train@sha256:a",
                                                 "env_needs": {"python": "3.11", "packages": ["polars==1.0"]}}, python="3.11")
        self.assertEqual(placed.options, {"pool": "risk-gpu-1"})
        self.assertTrue(placed.made.completes_image)
        body = self.posted()[0]
        self.assertEqual((body["image"], body["python"], body["idle"]), ("docker.io/me/train@sha256:a", "3.11", machines.PLACED_IDLE))
        self.assertIn("polars==1.0", body["packages"])
        # A function's runner has to read its call there.
        self.assertTrue(any(package.startswith("cloudpickle") for package in body["packages"]))

    def test_a_command_there_needs_no_runner(self):
        self.container_template()
        with mock.patch("zenthros.registry.anyone_can_read", return_value=True), \
                mock.patch("zenthros.registry.architectures", return_value=["amd64"]):
            machines.place("aws-spot", {"image": "me/x:1"})
        body = self.posted()[0]
        self.assertNotIn("packages", body)
        self.assertNotIn("python", body)

    def test_a_machine_that_cannot_prepare_what_it_was_made_with_says_why(self):
        # Found on RunPod: a package that conflicts with the image. Its agent
        # enrolled and said why, and the wait went on for 20 minutes of machines.
        self.container_template()
        made = {"name": "gpu-1", "template": "aws-spot", "pool": "risk-gpu-1", "ready": 0,
                "runtimeFailure": "adding pip==23.0 would change the image's pip"}
        self.machines[0] = {**self.machines[0], "machines": [made]}
        self.api.routes[("DELETE", "/v1/workspaces/risk/machines/gpu-1")] = (200, {})
        with mock.patch("zenthros.registry.anyone_can_read", return_value=True), \
                mock.patch("zenthros.registry.architectures", return_value=["amd64"]), \
                mock.patch("zenthros.machines._sleep") as slept, \
                self.assertRaisesRegex(errors.ValidationError, "would change the image's pip"):
            machines.place("aws-spot", {"image": "me/x:1", "env_needs": {"packages": ["pip==23.0"]}})
        self.assertEqual(slept.call_count, 0, "nothing to wait for")
        self.assertTrue([r for r in self.api.requests if r["method"] == "DELETE"], "the machine stayed, paid for")

    def test_an_image_its_hosts_cannot_read_makes_no_machine(self):
        self.container_template()
        with mock.patch("zenthros.registry.anyone_can_read", return_value=False), \
                self.assertRaisesRegex(errors.ValidationError, "needs a login"):
            machines.place("aws-spot", {"image": "me/private:1"})
        self.assertEqual(self.posted(), [])

    def test_an_image_for_another_architecture_makes_no_machine(self):
        self.container_template()
        with mock.patch("zenthros.registry.anyone_can_read", return_value=True), \
                mock.patch("zenthros.registry.architectures", return_value=["arm64"]), \
                self.assertRaisesRegex(errors.ValidationError, "only arm64"):
            machines.place("aws-spot", {"image": "me/x:1"})
        self.assertEqual(self.posted(), [])

    def test_a_vm_template_runs_the_jobs_image_with_no_machine_of_its_own(self):
        placed = machines.place("aws-spot", {"image": "me/x:1"})
        self.assertEqual(placed.options, {"pool": "aws-spot"})
        self.assertEqual(self.posted(), [])

    def test_your_own_gs_bucket_on_a_host_with_no_role_is_sealed_to_its_machine(self):
        template = dict(TEMPLATES["templates"][0], cloudIdentity=False, pythonPackages=None)
        self.machines = [{**TEMPLATES, "templates": [template]}]
        self.api.routes[("GET", "/v1/workspaces/risk/machines")] = (lambda _body: (200, self.machines[0]))
        self.api.routes[("GET", "/v1/workspaces/risk/targets")] = (200, {"targets": [{"name": "gpu-1", "id": "vm-9", "pool": "risk-gpu-1"}]})
        self.api.routes[("POST", "/v1/workspaces/risk/machines")] = (201, {"name": "gpu-1", "template": "aws-spot", "pool": "risk-gpu-1"})
        client = HTTPJobClient.__new__(HTTPJobClient)
        source = mock.Mock(encrypted_payload="sealed")
        source.materialization.env_name = "GOOGLE_STORE_KEY"
        with mock.patch("zenthros.remote.options._configured", {"store": "gs://b/z"}), \
                mock.patch("zenthros.userstore.machine_access", return_value=({}, [source])) as access:
            self.assertTrue(machines._needs_sealed_store(client, "aws-spot", template, "3.12", {}))
            carried = machines._sealed_store(machines.hub_client(), "gpu-1", "risk-gpu-1", {})
            self.assertFalse(machines._needs_sealed_store(client, "aws-spot", template, "3.12", {"secrets": {"GOOGLE_STORE_KEY": 1}}))
        self.assertEqual(access.call_args.args[:2], ("gs://b/z", "vm-9"))
        self.assertTrue(access.call_args.kwargs["no_role"])
        self.assertEqual(list(carried["secrets"]), ["GOOGLE_STORE_KEY"])

    def test_idle_seconds_and_where_it_applies(self):
        self.machines = [TEMPLATES, self.mine(ready=1)]
        machines.create("aws-spot", name="gpu-1", idle=1800)
        posted = [r for r in self.api.requests if r["method"] == "POST"]
        self.assertIn(b'"idle": "1800s"', posted[0]["body"])
        for target in ("local", "k8s:cluster-b"):
            with self.assertRaises(errors.ValidationError, msg=target):
                machines.create(target, idle="30m")

    def test_one_that_never_comes_up_is_deleted(self):
        self.machines = [TEMPLATES, self.mine()]
        with mock.patch.object(machines, "VM_READY_TIMEOUT", 0):
            with self.assertRaises(errors.WaitTimeout):
                machines.create("aws-spot", name="gpu-1")
        self.assertIn("api DELETE /machines/gpu-1", self.events)

    def test_a_machine_of_the_workspace_is_found_by_name_and_deleted_as_one(self):
        self.machines = [self.mine(ready=1)]
        m = machines.create("aws-spot", name="gpu-1")
        self.assertEqual(m.pool, "risk-gpu-1")
        self.assertFalse([r for r in self.api.requests if r["method"] == "POST"])
        self.assertEqual(machines.place("gpu-1", {}).options, {"pool": "risk-gpu-1"})
        machines.delete("gpu-1")
        self.assertIn("api DELETE /machines/gpu-1", self.events)
        self.assertEqual(self.docker.calls, [])

    def test_deleting_a_machine_says_it_takes_a_minute_or_waits_for_it(self):
        # The lab created the next machine before the last one was gone, and
        # paid for two: delete returned saying nothing (34.3).
        self.machines = [self.mine(ready=1)]
        with mock.patch("sys.stderr", new_callable=io.StringIO) as said:
            machines.delete("gpu-1")
        self.assertIn("gpu-1 is being deleted", said.getvalue())
        self.assertIn("wait=True", said.getvalue())
        self.machines = [self.mine(ready=1), self.mine(ready=1), self.mine(ready=1), TEMPLATES]
        with mock.patch.object(machines, "_sleep") as slept, mock.patch("sys.stderr", new_callable=io.StringIO) as said:
            machines.delete("gpu-1", wait=True)
        self.assertEqual(len(slept.call_args_list), 2)
        self.assertIn("gpu-1 is gone", said.getvalue())

    def test_on_a_template_is_a_machine_of_its_pool_with_nothing_to_do_or_a_new_one(self):
        placed = machines.place("aws-spot", {})
        self.assertEqual(placed.options, {"pool": "aws-spot"})
        self.assertIsNone(placed.made)
        self.assertFalse([r for r in self.api.requests if r["method"] == "POST"])

    def test_fresh_is_always_a_new_machine_of_the_template(self):
        placed = machines.on_a_new_machine(machines.place("aws-spot", {}))
        self.assertEqual(placed.options, {"pool": "aws-spot", "acquire": ["Create"]})
        self.assertIsNone(placed.made)

    def test_fresh_is_refused_on_what_has_no_other_machine(self):
        with self.assertRaises(errors.ValidationError) as caught:
            machines.on_a_new_machine(machines.Placement({"client": object()}, name="local"))
        self.assertIn("fresh=True", str(caught.exception))
        self.assertIn("template", str(caught.exception))

    def test_a_template_whose_python_differs_is_refused_before_a_machine(self):
        pinned = {**TEMPLATES, "templates": [dict(TEMPLATES["templates"][0], python="3.13")]}
        self.machines = [pinned]
        with self.assertRaises(errors.ValidationError) as caught:
            machines.place("aws-spot", {}, python="3.12")
        self.assertIn("3.13", str(caught.exception))
        self.assertIn("3.12", str(caught.exception))
        with self.assertRaises(errors.ValidationError):
            machines.place("aws-spot", {}, keep=True, python="3.12")
        self.assertFalse([r for r in self.api.requests if r["method"] == "POST"], "a machine was made")
        # Same minor (a patch release apart), or a command (python=None): it goes.
        self.assertEqual(machines.place("aws-spot", {}, python="3.13").options["pool"], "aws-spot")
        self.assertEqual(machines.place("aws-spot", {}, python=None).options["pool"], "aws-spot")

    def test_a_template_says_whether_a_job_needs_an_image_there_or_takes_none(self):
        # The lab's command on a containerd template failed "runtime
        # containerd requires workload.template.image" (40.1), and image= on a
        # template that runs jobs on the host went through (39.1).
        images = dict(TEMPLATES["templates"][0], name="images", runtimes=["systemd", "containerd"], defaultRuntime="containerd")
        host = dict(TEMPLATES["templates"][0], name="host", runtimes=["systemd"], defaultRuntime="systemd")
        self.machines = [{**TEMPLATES, "templates": [images, host]}]
        image = machines.python_image(machines.python_minor())
        for python in (None, machines.python_minor()):
            self.assertEqual(machines.place("images", {}, python=python).options, {"pool": "images", "image": image})
        self.assertEqual(machines.place("images", {"image": "me/x:1"}, python=None).options, {"pool": "images"})
        self.assertEqual(machines.place("host", {}, python=None).options, {"pool": "host"})
        with self.assertRaises(errors.ValidationError) as caught:
            machines.place("host", {"image": "me/x:1"}, python=None)
        self.assertIn("not in images", str(caught.exception))
        self.assertFalse([r for r in self.api.requests if r["method"] == "POST"], "a machine was made")

    def test_a_place_says_whether_it_runs_one_job_at_a_time(self):
        # A map's tasks there run one after another (7): the agent of a VM
        # and of This computer (a container) takes one job (maxJobs 1), a
        # machine made from a template is its own slot; a cluster's agent
        # takes several (maxJobs 0: no limit).
        vm = {**MI_PC, "backendId": "vm-1", "name": "mi-vm", "backendType": "vm", "maxJobs": 1}
        pc = {**MI_PC, "backendType": "container", "maxJobs": 1}
        cluster = {**MI_PC, "backendId": "k8s-1", "name": "mi-cluster", "backendType": "k8s", "maxJobs": 0}
        self.listed = [[pc, vm, cluster]]
        self.assertTrue(machines.place("mi-vm", {}).one_at_a_time)
        self.assertTrue(machines.place("mi-pc", {}).one_at_a_time)
        self.assertFalse(machines.place("mi-cluster", {}).one_at_a_time)
        self.machines = [self.mine(ready=1)]
        self.assertTrue(machines.place("gpu-1", {}, python=None).one_at_a_time)
        self.machines = [TEMPLATES]
        self.assertFalse(machines.place("aws-spot", {}, python=None).one_at_a_time, "a template makes several")

    def test_a_machine_made_from_that_template_is_refused_too(self):
        pinned = {**self.mine(ready=1), "templates": [dict(TEMPLATES["templates"][0], python="3.13.2")]}
        self.machines = [pinned]
        with self.assertRaises(errors.ValidationError):
            machines.place("gpu-1", {}, python="3.12")
        self.assertEqual(machines.place("gpu-1", {}, python="3.13").options, {"pool": "risk-gpu-1"})

    def runner_python(self, packages, store="s3://calls/zenthros/risk"):
        """A template whose python toolchain installs packages (None: the
        API cannot tell), in a Workspace whose store is store."""
        self.api.routes[("GET", "/v1/workspaces/risk")] = (200, {"name": "risk", "store": store})
        # Another Workspace's store is another session's: the process's one
        # client asks the Workspace once (HTTPJobClient.for_connection).
        jobs_http.forget_shared()
        view = dict(TEMPLATES["templates"][0], python="3.13")
        if packages is not None:
            view["pythonPackages"] = packages
        return {**TEMPLATES, "templates": [view]}

    def test_a_templates_python_without_the_runners_packages_takes_the_call(self):
        # The runner installs what it needs to read the call (the store's
        # client, cloudpickle) on any Python it runs on (RUNNER_PACKAGES_ENV):
        # a template whose toolchain lacks them is no reason to refuse it, nor
        # is a package zenthros install left on its machine (14).
        for store in ("s3://calls/zenthros/risk", "gs://calls/zenthros/risk"):
            self.machines = [self.runner_python([], store=store)]
            self.assertEqual(machines.place("aws-spot", {}, python="3.13").options["pool"], "aws-spot")

    def test_a_job_in_its_own_image_does_not_run_on_the_templates_python(self):
        # Found on GCP: a VM template with containerd and no packages refused a
        # call in a built environment, whose Python and packages are the image's.
        # The runner completes the image there (RUNNER_PACKAGES_ENV).
        self.machines = [self.runner_python([])]
        placed = machines.place("aws-spot", {"image": "me/x:1"}, python="3.13")
        self.assertEqual(placed.options, {"pool": "aws-spot"})
        # Nor is another minor there a reason: it is not the one that runs it.
        placed = machines.place("aws-spot", {"image": "me/x:1"}, python="3.11")
        self.assertEqual(placed.options, {"pool": "aws-spot"})

    def roleless(self, untrusted=False, machine_id="vm-7", minted=True):
        """A template whose machines have no cloud identity (Vast.ai, RunPod),
        the Workspace's machine gpu-1 of it (pool risk-gpu-1, its agent
        machine_id), in a Workspace whose hub gives the store's credentials
        (minted) or not."""
        view = self.runner_python(["boto3", "cloudpickle"])
        workspace = {"name": "risk", "store": "s3://calls/zenthros/risk", "storeRegion": "us-east-2"}
        if minted:
            workspace["storeCredentials"] = True
        self.api.routes[("GET", "/v1/workspaces/risk")] = (200, workspace)
        view["templates"][0].update(cloudIdentity=False, untrustedHost=untrusted)
        view["machines"] = self.mine(ready=1)["machines"]
        self.machines = [view]
        rows = [{"type": "VM", "name": "other", "pool": "risk-other", "id": "vm-9"},
                {"type": "VM", "name": "gpu-1", "pool": "risk-gpu-1", "id": machine_id},
                {"type": "Template", "name": "aws-spot", "pool": "aws-spot"}]
        self.api.routes[("GET", "/v1/workspaces/risk/targets")] = (200, {"targets": rows})
        return machines.Machine(name="gpu-1", target="aws-spot", pool="risk-gpu-1")

    def own_bucket(self):
        """Your own bucket, whose credentials are minted here and sealed to
        the machine up now (userstore.machine_access, mocked: sealed-NAME
        for each)."""
        sources = []
        for name in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"):
            source = mock.Mock(encrypted_payload=f"sealed-{name}")
            source.materialization.env_name = name
            sources.append(source)
        configured = mock.patch("zenthros.remote.options._configured", {"store": "s3://mine/z"})
        access = mock.patch("zenthros.userstore.machine_access", return_value=({"AWS_REGION": "eu-west-1"}, sources))
        configured.start()
        self.addCleanup(configured.stop)
        self.sealed_to = access.start()
        self.addCleanup(access.stop)

    def posted_machines(self):
        return [r for r in self.api.requests if r["method"] == "POST" and r["path"].endswith("/machines")]

    def test_a_call_on_a_machine_without_a_cloud_identity_names_the_stores_credentials(self):
        # Its machine has no role to read the store with: the call names the
        # hub's credentials (zenthros-store), which the controller seals to
        # the machine the job goes to as it sends it, and renews while it
        # runs. No machine is looked up, nothing is sealed here. The job
        # still goes through its pool.
        mi = self.roleless()
        mine = {"HF_TOKEN": object()}
        placed = machines.place(mi, {"secrets": mine, "env": {"MODE": "x"}}, python="3.13")
        self.assertEqual(placed.options["pool"], "risk-gpu-1")
        self.assertNotIn("backend", placed.options)
        secrets = placed.options["secrets"]
        self.assertIs(secrets["HF_TOKEN"], mine["HF_TOKEN"])
        for name in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"):
            self.assertEqual((secrets[name].type, secrets[name].payload), ("zenthros-store", None))
        self.assertEqual(placed.options["env"], {"AWS_REGION": "us-east-2", "MODE": "x"})
        # By its name too.
        self.assertEqual(machines.place("gpu-1", {}, python="3.13").options["pool"], "risk-gpu-1")
        self.assertNotIn("/v1/workspaces/risk/targets", [r["path"] for r in self.api.requests])

    def test_an_outage_is_no_answer_that_the_machine_needs_no_credentials(self):
        # A 503 from the Workspace's machines (an API rollout) read as "no
        # templates" said the machine needs no credentials: the job went
        # without them and could not read its call there. The outage is
        # raised; only a 404 says there is nothing (R4 ronda 3, G2).
        mi = self.roleless()
        self.api.routes[("GET", "/v1/workspaces/risk/machines")] = (
            503, {"kind": "Status", "message": "rolling out", "reason": "ServiceUnavailable", "code": 503})
        with mock.patch.object(jobs_http, "_sleep"), mock.patch.object(machines, "_sleep"), \
                self.assertRaises(errors.TransientError):
            machines.place(mi, {}, python="3.13")

    def test_a_call_on_the_template_goes_to_its_pool_with_the_hubs_credentials_named(self):
        # Sealed by the controller to whichever machine the job goes to: no
        # machine is made first for the call.
        self.roleless()
        self.machines = [{**self.machines[0], "machines": []}]  # none made of it
        placed = machines.place("aws-spot", {}, python="3.13")
        self.assertIsNone(placed.made)
        self.assertEqual(placed.options["pool"], "aws-spot")
        self.assertEqual(placed.options["secrets"]["AWS_ACCESS_KEY_ID"].type, "zenthros-store")
        self.assertEqual(self.posted_machines(), [])

    def test_a_call_on_the_template_with_your_bucket_gets_a_machine_first(self):
        # The machine a call on the template would get does not exist yet:
        # one is made for the call (and goes with its result), then your
        # bucket's credentials are sealed to it.
        self.roleless()
        self.own_bucket()
        self.api.routes[("POST", "/v1/workspaces/risk/machines")] = (201, {"name": "aws-spot-ab12", "template": "aws-spot",
                                                                           "pool": "risk-gpu-1"})
        listed = {**self.machines[0], "machines": []}  # none made of it yet
        up = {**listed, "machines": [{"name": "aws-spot-ab12", "template": "aws-spot", "pool": "risk-gpu-1", "ready": 1}]}
        self.machines = [listed, up]
        placed = machines.place("aws-spot", {}, python="3.13")
        self.assertEqual(placed.made.name, "aws-spot-ab12")
        self.assertEqual(placed.options["pool"], "risk-gpu-1")
        self.assertNotIn("acquire", placed.options)
        self.assertEqual(self.sealed_to.call_args.args[1], "vm-7")
        self.assertEqual(placed.options["secrets"]["AWS_ACCESS_KEY_ID"].payload, "sealed-AWS_ACCESS_KEY_ID")
        # Made for this call alone: it boots now and still ends after its
        # idle, should this process be gone before it deletes it (audit
        # 2026-10-16 AUD-041). It was a machine kept up for ever.
        import json
        made = [json.loads(r["body"]) for r in self.posted_machines()]
        self.assertEqual(made, [{"template": "aws-spot", "name": made[0]["name"], "idle": machines.PLACED_IDLE, "boot": True}])

    def test_a_moment_the_api_is_away_after_the_boot_keeps_the_machine(self):
        # The machine made for the call is up; the API answering 503 for a
        # moment while its machine is looked up to seal to is waited out, as
        # the boot is. Raised, the machine just booted was deleted (final
        # review of Ola J, second pass).
        self.roleless()
        self.own_bucket()
        self.api.routes[("POST", "/v1/workspaces/risk/machines")] = (201, {"name": "aws-spot-ab12", "template": "aws-spot",
                                                                           "pool": "risk-gpu-1"})
        listed = {**self.machines[0], "machines": []}  # none made of it yet
        self.machines = [listed, {**listed, "machines": [{"name": "aws-spot-ab12", "template": "aws-spot",
                                                          "pool": "risk-gpu-1", "ready": 1}]}]
        rows = self.api.routes[("GET", "/v1/workspaces/risk/targets")][1]
        down = (503, {"kind": "Status", "message": "rolling out", "reason": "ServiceUnavailable", "code": 503})
        answers = [down, (200, rows)]
        self.api.routes[("GET", "/v1/workspaces/risk/targets")] = lambda _b: answers.pop(0) if len(answers) > 1 else answers[0]
        with mock.patch.object(machines, "_sleep"):
            placed = machines.place("aws-spot", {}, python="3.13")
        self.assertIn("AWS_ACCESS_KEY_ID", placed.options["secrets"])
        self.assertFalse([r for r in self.api.requests if r["method"] == "DELETE"], "the machine was deleted")

    def test_a_third_partys_host_gets_them_only_when_the_caller_accepts(self):
        # A Vast.ai host's owner can read them, as any secret sent there
        # (SEC-6): refused before anything is made, unless configured.
        from zenthros import remote

        mi = self.roleless(untrusted=True)
        for on in (mi, "aws-spot"):
            with self.assertRaises(errors.ValidationError) as caught:
                machines.place(on, {}, python="3.13")
            self.assertIn("untrusted_host_secrets=True", str(caught.exception))
            self.assertIn("zenthros.run(", str(caught.exception))
        self.assertFalse([r for r in self.api.requests if r["method"] == "POST"], "a machine was made")
        with remote.configure(untrusted_host_secrets=True):
            self.assertIn("AWS_ACCESS_KEY_ID", machines.place(mi, {}, python="3.13").options["secrets"])

    def test_what_needs_no_credentials_gets_none(self):
        mi = self.roleless()
        # A command reads no call; a caller that brings the store's.
        self.assertNotIn("secrets", machines.place(mi, {}, python=None).options)
        brought = {"secrets": {"AWS_ACCESS_KEY_ID": object(), "AWS_SECRET_ACCESS_KEY": object()}}
        self.assertIs(machines.place(mi, brought, python="3.13").options.get("secrets", brought["secrets"]),
                      brought["secrets"])
        # A template with an identity, or an API that does not say.
        for says in (True, None):
            view = self.runner_python(["boto3", "cloudpickle"])
            if says is not None:
                view["templates"][0]["cloudIdentity"] = says
            view["machines"] = self.mine(ready=1)["machines"]
            self.machines = [view]
            self.assertNotIn("secrets", machines.place(mi, {}, python="3.13").options)
        # A store that is not S3.
        view = self.runner_python(["cloudpickle"], store="file:///shared/calls")
        view["templates"][0]["cloudIdentity"] = False
        view["machines"] = self.mine(ready=1)["machines"]
        self.machines = [view]
        self.assertNotIn("secrets", machines.place(mi, {}, python="3.13").options)

    def test_a_machine_made_for_the_call_goes_if_it_cannot_be_sealed_to(self):
        self.roleless(machine_id="")
        self.own_bucket()
        self.api.routes[("POST", "/v1/workspaces/risk/machines")] = (201, {"name": "aws-spot-ab12", "template": "aws-spot",
                                                                           "pool": "risk-gpu-1"})
        self.api.routes[("DELETE", "/v1/workspaces/risk/machines/aws-spot-ab12")] = (200, {"name": "aws-spot-ab12"})
        listed = {**self.machines[0], "machines": []}  # none made of it yet
        self.machines = [listed, {**listed, "machines": [{"name": "aws-spot-ab12", "template": "aws-spot",
                                                          "pool": "risk-gpu-1", "ready": 1}]}]
        with self.assertRaises(errors.ValidationError):
            machines.place("aws-spot", {}, python="3.13")
        self.assertIn("DELETE /v1/workspaces/risk/machines/aws-spot-ab12",
                      [f"{r['method']} {r['path']}" for r in self.api.requests])

    def test_no_machine_up_or_no_role_to_mint_is_said_before_the_call(self):
        mi = self.roleless(machine_id="")
        with mock.patch("zenthros.remote.options._configured", {"store": "s3://mine/z"}), \
                self.assertRaises(errors.ValidationError) as caught:
            machines.place(mi, {}, python="3.13")
        self.assertIn("no machine up", str(caught.exception))
        # Only a call wakes an asleep machine: the answer says which (it said
        # "again once targets shows it ready", and the caller guessed).
        self.assertIn("zenthros.run('true', on='gpu-1')", str(caught.exception))
        mi = self.roleless(minted=False)
        with self.assertRaises(errors.ValidationError) as caught:
            machines.place(mi, {}, python="3.13")
        self.assertIn("credentials", str(caught.exception))

    def test_a_machine_object_made_from_a_template_is_checked_too(self):
        # create(template) then submit(on=mi): the same template, the same
        # checks, before the call is sent.
        mi = machines.Machine(name="gpu-1", target="aws-spot", pool="risk-gpu-1")
        pinned = {**self.mine(), "templates": [dict(TEMPLATES["templates"][0], python="3.13.2")]}
        self.machines = [pinned]
        with self.assertRaises(errors.ValidationError):
            machines.place(mi, {}, python="3.12")
        self.assertEqual(machines.place(mi, {}, python="3.13").options, {"pool": "risk-gpu-1"})
        # A command asks its template too, once: whether a job there needs
        # an image (40.1).
        before = len(self.api.requests)
        self.assertEqual(machines.place(mi, {}).options, {"pool": "risk-gpu-1"})
        self.assertEqual([r["path"] for r in self.api.requests[before:]], ["/v1/workspaces/risk/machines"])

    def test_a_service_on_a_template_without_its_port_is_refused_before_a_machine(self):
        # A service there is reachable only on what its pool exposes
        # (exposedPorts): the controller would refuse it after the fact.
        served = {**TEMPLATES, "templates": [dict(TEMPLATES["templates"][0], ports=[8000])]}
        self.machines = [served]
        for keep in (False, True):
            with self.assertRaises(errors.ValidationError) as caught:
                machines.place("aws-spot", {}, keep=keep, ports=[9000])
            self.assertIn("9000", str(caught.exception))
            self.assertIn("[8000]", str(caught.exception))
            self.assertIn("create('local', ports=[9000])", str(caught.exception))
        self.assertFalse([r for r in self.api.requests if r["method"] == "POST"], "a machine was made")
        self.assertEqual(machines.place("aws-spot", {}, ports=[8000]).options["pool"], "aws-spot")
        # A function, not a service: no port to check.
        self.assertEqual(machines.place("aws-spot", {}, ports=None).options["pool"], "aws-spot")
        self.machines = [TEMPLATES]
        with self.assertRaises(errors.ValidationError) as caught:
            machines.place("aws-spot", {}, ports=[8000])
        self.assertIn("publishes no port", str(caught.exception))

    def test_a_service_on_a_machine_made_from_that_template_is_refused_too(self):
        self.machines = [{**self.mine(ready=1), "templates": [dict(TEMPLATES["templates"][0], ports=[8000])]}]
        with self.assertRaises(errors.ValidationError):
            machines.place("gpu-1", {}, ports=[9000])
        self.assertEqual(machines.place("gpu-1", {}, ports=[8000]).options, {"pool": "risk-gpu-1"})

    def test_a_template_without_a_pinned_python_is_not_checked(self):
        for version in ("", "3"):
            self.machines = [{**TEMPLATES, "templates": [dict(TEMPLATES["templates"][0], python=version)]}]
            self.assertEqual(machines.place("aws-spot", {}, python="3.12").options["pool"], "aws-spot")

    def test_on_a_template_with_keep_is_a_machine_that_stays(self):
        self.machines = [TEMPLATES, TEMPLATES, self.mine(ready=1)]
        placed = machines.place("aws-spot", {}, keep=True)
        self.assertEqual(placed.options, {"pool": "risk-gpu-1"})
        self.assertEqual(placed.made.pool, "risk-gpu-1")
        posted = [r for r in self.api.requests if r["method"] == "POST"]
        self.assertTrue(posted and b'"template": "aws-spot"' in posted[0]["body"])
        # A machine kept on purpose has no idle: it stays until deleted.
        self.assertNotIn(b'"idle"', posted[0]["body"])
        self.assertNotIn(b'"boot"', posted[0]["body"])


def made(name, ready=0, allocated=0, provisioning=0, idle="", **more):
    return {"name": name, "template": "aws-spot", "pool": f"risk-{name}", "ready": ready, "allocated": allocated,
            "provisioning": provisioning, **({"idle": idle} if idle else {}), **more}


class MadeOfATemplateTest(Env):
    """on= a template takes a machine the Workspace made of it before its
    pool makes another: a call on="gcp-chica" made a second VM next to the
    gcp-chica-9a99 the person had made, past a limit of 1, and the one they
    made went unused."""

    def setUp(self):
        super().setUp()
        self.addCleanup(machines._sent.clear)
        self.answer = {**TEMPLATES, "machines": []}
        self.api.routes[("GET", "/v1/workspaces/risk/machines")] = lambda _body: (200, self.answer)

    def have(self, *mine, used=None, **template):
        machines._sent.clear()  # another moment: what was sent before is known
        self.answer = {"templates": [dict(TEMPLATES["templates"][0], used=len(mine) if used is None else used, **template)],
                       "machines": list(mine)}

    def test_a_single_call_takes_a_ready_machine_then_an_asleep_one_then_the_pool(self):
        self.have(made("gpu-2", allocated=1), made("gpu-1", ready=1))
        placed = machines.place("aws-spot", {})
        self.assertEqual((placed.options, placed.name, placed.one_at_a_time), ({"pool": "risk-gpu-1"}, "gpu-1", True))
        self.have(made("gpu-2", allocated=1), made("gpu-1", idle="30m0s"))
        self.assertEqual(machines.place("aws-spot", {}).options, {"pool": "risk-gpu-1"}, "asleep: the call starts it")
        # Busy, with room for another under the limit: the pool makes one.
        self.have(made("gpu-1", allocated=1))
        self.assertEqual(machines.place("aws-spot", {}).options, {"pool": "aws-spot"})
        # Busy at the limit: it waits its turn there, never past the limit.
        self.have(made("gpu-1", allocated=1), made("gpu-2", provisioning=1))
        self.assertIn(machines.place("aws-spot", {}).options["pool"], ("risk-gpu-1", "risk-gpu-2"))
        # None made: the pool.
        self.have()
        self.assertEqual(machines.place("aws-spot", {}).options, {"pool": "aws-spot"})
        self.assertFalse([r for r in self.api.requests if r["method"] == "POST"], "a machine was made")

    def test_calls_sent_in_a_row_go_to_different_machines(self):
        # The hub says a machine is taken only some time after a call was
        # sent there: until then its answer is the same for each.
        two = (made("gpu-1", ready=1), made("gpu-2", ready=1))
        self.have(*two, limit=5)
        first, second = machines.place("aws-spot", {}), machines.place("aws-spot", {})
        self.assertEqual((first.name, second.name), ("gpu-1", "gpu-2"))
        self.assertEqual(machines.place("aws-spot", {}).options, {"pool": "aws-spot"}, "both taken, with room for another")
        # At the limit, each waits where the fewest do.
        self.have(*two, limit=2)
        waits = [machines.place("aws-spot", {}).name for _ in range(4)]
        self.assertEqual((waits.count("gpu-1"), waits.count("gpu-2")), (2, 2))

    def test_a_call_after_another_ended_goes_to_the_same_machine(self):
        # Where a class may be loaded, and no machine is made for it.
        self.have(made("gpu-1", ready=1), made("gpu-2", ready=1), limit=5)
        first = machines.place("aws-spot", {})
        first.sent.over = True  # its result was read
        second = machines.place("aws-spot", {})
        self.assertEqual((first.name, second.name), ("gpu-1", "gpu-1"))
        # Nobody read its result: its job says whether it ended.
        second.sent.job = "zr-a-1"
        for phase, taken in (("Running", "gpu-2"), ("Succeeded", "gpu-1")):
            self.api.routes[("GET", "/v1/workspaces/risk/jobs/zr-a-1")] = (200, {
                "metadata": {"name": "zr-a-1"}, "status": {"phase": phase}})
            self.assertEqual(machines._made_choice(*machines._made(machines.hub_client()), "aws-spot"), taken)

    def test_whether_they_ended_is_asked_once_for_each_machine_and_at_once(self):
        self.have(*(made(f"gpu-{number}", ready=1) for number in range(8)), limit=8)
        with mock.patch.object(HTTPJobClient, "job_status", return_value=mock.Mock(phase="Running")):
            for number in range(24):  # three each: a machine runs them in turn
                machines.place("aws-spot", {}).sent.job = f"zr-a-{number}"
        last = [sent.job for sent in machines._sent if sent.machine == "gpu-3"][-1]
        asked, together = [], threading.Barrier(8)

        def status(job):
            asked.append((job, machines._choosing.locked()))
            together.wait(5)
            return mock.Mock(phase="Succeeded" if job == last else "Running")

        with mock.patch.object(HTTPJobClient, "job_status", side_effect=status):
            self.assertEqual(machines.place("aws-spot", {}).name, "gpu-3", "it ran the three")
        self.assertEqual((len(asked), any(locked for _, locked in asked)), (8, False))

    def test_one_machine_is_asked_about_on_the_connection_there_is(self):
        self.have(made("gpu-1", ready=1), limit=1)
        machines.place("aws-spot", {}).sent.job = "zr-a-1"
        asked_by = []
        with mock.patch.object(HTTPJobClient, "job_status", side_effect=lambda _job: asked_by.append(
                threading.current_thread()) or mock.Mock(phase="Succeeded")):
            machines.place("aws-spot", {})
        self.assertEqual(asked_by, [threading.current_thread()], "a thread of its own opens a connection of its own")

    def test_a_call_still_being_sent_has_not_ended_with_a_later_one(self):
        """Its files take a while: one sent after it, to the same machine, ran
        and ended meanwhile."""
        self.have(made("gpu-1", ready=1), limit=1)
        now = time.monotonic()
        being_sent = machines.Sent("gpu-1", now - 2)
        machines._sent[:] = [being_sent, machines.Sent("gpu-1", now - 1, "zr-a-1")]
        with mock.patch.object(HTTPJobClient, "job_status", return_value=mock.Mock(phase="Succeeded")):
            machines.place("aws-spot", {})
        self.assertFalse(being_sent.over)
        self.assertIs(machines._sent[0], being_sent, "a call that the machine still has to run")

    def test_a_call_that_was_not_sent_takes_no_machine(self):
        from zenthros.remote import call

        self.have(made("gpu-1", ready=1), limit=5)

        def refused(_where, _options):
            raise errors.ValidationError("no")
        for _ in range(2):
            with self.assertRaises(errors.ValidationError):
                call._placed_call("aws-spot", {}, False, refused)
        self.assertEqual(machines.place("aws-spot", {}).name, "gpu-1")

    def test_what_the_call_cannot_take_is_passed_over(self):
        # One that cannot start (its runtime failed, a cap holds it) is no
        # place for a call; keep= and fresh= ask for a machine of their own.
        self.have(made("gpu-1", ready=1, runtimeFailure="no space"), made("gpu-2", ready=1, held="cap"), used=1)
        self.assertEqual(machines.place("aws-spot", {}).options, {"pool": "aws-spot"})
        self.have(made("gpu-1", ready=1))
        fresh = machines.on_a_new_machine(machines.place("aws-spot", {}, fresh=True))
        self.assertEqual(fresh.options, {"pool": "aws-spot", "acquire": ["Create"]})
        # A Container template's machine is its image: another image is a machine of its own.
        self.have(made("gpu-1", ready=1), machineKind="Container")
        self.assertEqual(machines._made_choice(*machines._made(machines.hub_client()), "aws-spot", image="me/x:1"), "")
        self.assertEqual(machines._made_choice(*machines._made(machines.hub_client()), "aws-spot"), "gpu-1")

    def test_a_made_machine_its_backend_names_still_goes_through_its_pool(self):
        # /backends names a made machine's agent by the machine's name: found
        # there, it is still that machine's pool the call goes to (one at a
        # time, its store's credentials sealed to it), never its backend.
        self.listed = [[{**MI_PC, "backendId": "vm-7", "name": "gpu-1", "backendType": "vm", "ownership": "Managed"}]]
        self.have(made("gpu-1", ready=1))
        placed = machines.place("gpu-1", {})
        self.assertEqual((placed.options, placed.one_at_a_time), ({"pool": "risk-gpu-1"}, True))

    def test_an_automatic_machine_by_its_name_goes_to_its_template(self):
        auto = {**MI_PC, "backendId": "vm-9", "name": "aws-spot-auto-9f3e", "backendType": "vm", "ownership": "Managed"}
        self.listed = [[auto]]
        self.assertEqual(machines.place("aws-spot-auto-9f3e", {}).options, {"pool": "aws-spot"})
        self.listed = [[]]  # ended since it was listed
        self.assertEqual(machines.place("aws-spot-auto-9f3e", {}).options, {"pool": "aws-spot"})
        # An attached machine its owner named so is that machine.
        self.listed = [[{**auto, "ownership": "External"}]]
        self.assertEqual(machines.place("aws-spot-auto-9f3e", {}).options["backend"], "vm-9")

    def test_deleting_an_automatic_machine_says_it_ends_by_itself(self):
        self.listed = [[{**MI_PC, "backendId": "vm-9", "name": "aws-spot-auto-9f3e", "backendType": "vm",
                         "ownership": "Managed"}]]
        self.api.routes[("GET", "/v1/workspaces/risk/targets")] = (200, {"targets": [
            {"type": "VM", "name": "aws-spot-auto-9f3e", "auto": True, "template": "aws-spot", "pool": "aws-spot", "id": "vm-9",
             "reason": "made for this Workspace's jobs on aws-spot; it ends 10m0s after its last job"}]})
        with self.assertRaises(errors.ValidationError) as caught:
            machines.delete("aws-spot-auto-9f3e")
        said = str(caught.exception)
        self.assertIn("ends 10m0s after its last job", said)
        self.assertIn("nothing to delete", said)
        self.assertFalse([r for r in self.api.requests if r["method"] == "DELETE"], "it was retired")

    def test_a_map_spreads_over_the_machines_made_of_the_template(self):
        self.have(made("gpu-2", allocated=1), made("gpu-1", idle="30m0s"), made("gpu-3", held="cap"))
        self.assertEqual(machines.made_of("aws-spot"), ["gpu-1", "gpu-2"])
        self.assertEqual(machines.made_of("mi-pc"), [])
        self.assertEqual(machines.made_of("aws-spot", image="me/x:1"), ["gpu-1", "gpu-2"], "a VM runs each job's image")
