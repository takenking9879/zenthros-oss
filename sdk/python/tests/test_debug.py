# SPDX-License-Identifier: Apache-2.0

"""zenthros debug: one file with what someone needs to look into a job, and no
key in it: the values of its env, keys and signatures in its log and its
status, and the session's own token, whatever its shape."""

import base64
import io
import json
import os
import tempfile
import unittest
from unittest import mock

from zenthros import cli, errors, mcp, redact, tools
from zenthros.jobs.handle import ReportView
from zenthros.remote import carried
from zenthros.remote.callformat import RESULT_REPORT

TOKEN = "s3ssion-token-of-no-known-shape"
CLOUD_SECRET = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
HF_TOKEN = "hf_kLmNoPqRsTuVwXyZ0123456789"
PLANTED = [
    TOKEN, CLOUD_SECRET, HF_TOKEN,
    "AKIAIOSFODNN7EXAMPLE",
    "Bearer abc.def.ghi",
    "MIIEvQIBADANBgkqhkiG9w0BAQEFAASC",
    "X-Amz-Signature=deadbeef0123",
    "X-Amz-Security-Token=FQoGZXIvYXdzEJr",
    "zt1_abcdef0123456789_jointoken",
    "tskey-auth-k123456CNTRL-abcdef",
    "print('the code')",
]
LOG = "\n".join([
    "starting",
    "using key AKIAIOSFODNN7EXAMPLE",
    "Authorization: Bearer abc.def.ghi",
    "-----BEGIN PRIVATE KEY-----",
    "MIIEvQIBADANBgkqhkiG9w0BAQEFAASC",
    "-----END PRIVATE KEY-----",
    "GET https://bucket.s3.amazonaws.com/k?X-Amz-Signature=deadbeef0123&X-Amz-Security-Token=FQoGZXIvYXdzEJr",
    "Traceback: MemoryError",
]) + "\n"
# What it hides: two env values, five keys of the log (its private key's
# three lines become one), two of the message, and the token in an
# annotation.
HIDDEN = 10


def job():
    return {
        "metadata": {"name": "zr-x", "managedFields": [{"manager": "zenthros-api"}],
                     "annotations": {"note": f"sent with {TOKEN}"}},
        "spec": {"workload": {"template": {
            "env": [{"name": "AWS_SECRET_ACCESS_KEY", "value": CLOUD_SECRET}, {"name": "HF_TOKEN", "value": HF_TOKEN},
                    {"name": "EMPTY"}],
            "source": {"inline": base64.b64encode(b"print('the code')").decode()}}}},
        "status": {"phase": "Failed", "message": "join with zt1_abcdef0123456789_jointoken and tskey-auth-k123456CNTRL-abcdef",
                   "lease": {"backendID": "b-1"}},
        "waitingFor": "", "cause": "job",
    }


class Hub:
    """A Workspace's client, as debug reads it."""

    transport = "zenthros-api"
    server = "https://hub.example"
    workspace = "team"
    hub_release = "v1.2.3"

    def __init__(self, log=LOG):
        self.log = log

    def credential(self):
        return TOKEN

    def job_object(self, name):
        return job()

    def latest_reports(self, name):
        result = {"uri": "s3://b/r", "sha256": "0" * 64, carried.BYTES_KEY: base64.b64encode(b"the value").decode()}
        return [ReportView(job_id=name, producer_id="runner", payload={RESULT_REPORT: result}, final=True, sequence=3)]

    def job_cost(self, name):
        return {"cost": 0.12}

    def logs(self, name, tail=None):
        lines = self.log.splitlines()
        return "\n".join(lines[-tail:] if tail else lines) + "\n"

    def targets(self):
        return {"targets": [{"name": "other", "id": "b-0"}, {"name": "gpu-box", "id": "b-1", "type": "External"}]}


class DebugTest(unittest.TestCase):
    def setUp(self):
        patch = mock.patch("zenthros.tools.client_of_job", lambda name: self.client)
        patch.start()
        self.addCleanup(patch.stop)
        self.client = Hub()
        env = mock.patch.dict(os.environ)
        env.start()
        self.addCleanup(env.stop)
        os.environ.pop("ZENTHROS_API_KEY", None)

    def test_no_key_leaves_and_it_says_how_many_it_hid(self):
        answer = tools.debug("zr-x")
        written = json.dumps(answer)
        for secret in PLANTED:
            self.assertNotIn(secret, written)
        self.assertEqual(answer["hidden"], HIDDEN)
        template = answer["object"]["spec"]["workload"]["template"]
        self.assertEqual([entry["name"] for entry in template["env"]], ["AWS_SECRET_ACCESS_KEY", "HF_TOKEN", "EMPTY"],
                         "the names say what the job had; only the values go")
        self.assertEqual(template["source"]["inline"]["size"], len(base64.b64encode(b"print('the code')")))
        self.assertEqual(len(template["source"]["inline"]["sha256"]), 64)
        self.assertNotIn("managedFields", answer["object"]["metadata"])
        self.assertEqual(answer["object"]["cause"], "job")
        self.assertNotIn(base64.b64encode(b"the value").decode(), written, "a result's own bytes stay out")
        self.assertEqual(answer["reports"][0]["payload"][RESULT_REPORT][carried.BYTES_KEY], "<the result, left out>")
        self.assertEqual(answer["machine"]["name"], "gpu-box")
        self.assertEqual(answer["cost"], {"cost": 0.12})
        self.assertIn("Traceback: MemoryError", answer["log"])
        self.assertEqual((answer["server"], answer["workspace"]), ("https://hub.example", "team"))
        self.assertEqual(answer["versions"]["hub"], "v1.2.3")

    def test_a_key_in_the_environment_is_hidden_too(self):
        key = "zen_" + base64.urlsafe_b64encode(b'{"server":"s","workspace":"w","token":"t"}').decode().rstrip("=")
        os.environ["ZENTHROS_API_KEY"] = key
        # Glued to a word, no shape finds it: being the session's key does.
        self.client.log = f"echo x{key}\n"
        self.assertNotIn(key, json.dumps(tools.debug("zr-x")))

    def test_an_env_value_the_job_printed_is_hidden_too(self):
        # Of no known shape: being one of the job's env values hides it.
        self.client.log = f"settings: {CLOUD_SECRET} and {HF_TOKEN}\nDEBUG=1\n"
        answer = tools.debug("zr-x")
        self.assertEqual(answer["log"][0], "settings: <hidden> and <hidden>")
        self.assertEqual(answer["log"][1], "DEBUG=1", "a short value is no secret, and stays")
        self.assertEqual(answer["hidden"], 2 + 2 + 2 + 1, "env, the log, the message, the annotation")

    def test_a_manifest_with_its_own_env_and_inline_text_is_read(self):
        def manifest(name):
            obj = job()
            obj["spec"]["workload"]["template"] = {"manifest": {"spec": {
                "containers": [{"env": [{"name": "TOKEN_FROM", "valueFrom": {"secretKeyRef": {"name": "s"}}},
                                        "not an entry", {"name": "PLAIN", "value": "a-plain-value-of-the-job"}]}],
                "config": {"inline": "not base64 at all!"}}}}
            return obj

        self.client.job_object = manifest
        answer = tools.debug("zr-x")
        spec = answer["object"]["spec"]["workload"]["template"]["manifest"]["spec"]
        self.assertEqual(spec["containers"][0]["env"][2]["value"], redact.HIDDEN)
        self.assertEqual(spec["containers"][0]["env"][1], "not an entry")
        self.assertEqual(spec["config"]["inline"]["size"], len("not base64 at all!"))

    def test_the_session_token_left_in_refuses_it(self):
        with mock.patch("zenthros.redact.tree", lambda value, exact=(): (value, 0)), \
                self.assertRaises(errors.ValidationError):
            tools.debug("zr-x")
        with self.assertRaises(errors.ValidationError):
            redact.refuse_if_left(json.dumps({"a": f"x{TOKEN}y"}), [TOKEN])
        redact.refuse_if_left(json.dumps({"a": "nothing"}), [TOKEN, ""])

    def test_a_part_that_cannot_be_read_leaves_the_others(self):
        def broken(*args, **kwargs):
            raise errors.TransientError(f"the hub did not answer ({TOKEN})")

        self.client.job_cost = broken
        self.client.targets = broken
        with mock.patch("zenthros.tools._log_text", broken):
            answer = tools.debug("zr-x")
        self.assertIn("did not answer", answer["cost"]["error"])
        self.assertIn("error", answer["machine"])
        self.assertIn("error", answer["log"])
        self.assertNotIn(TOKEN, json.dumps(answer), "an error's text is hidden as the rest")
        self.assertEqual(answer["object"]["status"]["phase"], "Failed")
        self.assertEqual(answer["versions"]["wire"], tools.WIRE)

    def test_a_job_that_cannot_be_read_still_gives_the_versions(self):
        def gone(name):
            raise errors.NotFound("no job zr-x")

        self.client.job_object = gone
        answer = tools.debug("zr-x")
        self.assertIn("no job zr-x", answer["object"]["error"])
        self.assertNotIn("machine", answer)
        self.assertTrue(answer["versions"]["sdk"])

    def test_the_file_keeps_the_end_of_a_long_log_within_its_size(self):
        self.client.log = "".join(f"line {i} " + "x" * 3000 + "\n" for i in range(400))
        answer = tools.debug("zr-x")
        self.assertEqual(len(answer["log"]), tools.DEBUG_LOG_LINES)
        self.assertTrue(all(len(line) <= tools.DEBUG_LINE_CHARS for line in answer["log"]))
        self.assertLessEqual(len(tools.debug_json(answer).encode()), tools.DEBUG_MAX_BYTES)
        written = tools.debug_json(answer, limit=100_000)
        self.assertLessEqual(len(written.encode()), 100_000)
        kept = json.loads(written)
        self.assertTrue(kept["log"][-1].startswith("line 399 "), "the end of the log is what tells")
        self.assertEqual(kept["log_lines_left_out"] + len(kept["log"]), tools.DEBUG_LOG_LINES)
        self.assertIn("reports", kept, "the log goes first")

    def test_the_command_writes_it_and_says_what_is_in_it(self):
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, "out.json")
            out = io.StringIO()
            self.assertEqual(cli.main(["debug", "zr-x", "-o", path], out=out), 0)
            with open(path, encoding="utf-8") as handle:
                written = handle.read()
        self.assertNotIn(TOKEN, written)
        self.assertEqual(json.loads(written)["job"], "zr-x")
        said = out.getvalue()
        self.assertIn(f"✓ {path} (", said)
        self.assertIn("the job, where the hub sent it and why, its machine, the last 6 log lines, versions."
                      f"\n  {HIDDEN} values hidden: keys, tokens, passwords and the job's env values. ", said)
        self.assertIn("Read it before you send it to your hub's administrator.", said)

    def test_an_agent_gets_fewer_log_lines(self):
        self.client.log = "".join(f"line {i}\n" for i in range(300))
        stdin = io.StringIO(json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                                        "params": {"name": "debug", "arguments": {"job": "zr-x"}}}) + "\n")
        stdout = io.StringIO()
        mcp.serve(stdin, stdout, session="s1")
        result = json.loads(stdout.getvalue())["result"]
        self.assertFalse(result["isError"], result)
        answer = json.loads(result["content"][0]["text"])
        self.assertEqual(len(answer["log"]), mcp.DEBUG_LOG_LINES)
        self.assertEqual(answer["log"][-1], "line 299")


if __name__ == "__main__":
    unittest.main()


class ShapesTest(unittest.TestCase):
    """What redact hides by its shape alone, and what it leaves."""

    def test_each_shape_is_hidden(self):
        for secret, line in [
            ("hf_aBcDeFgHiJkLmNoPqRsTuVwXyZ", "HF hf_aBcDeFgHiJkLmNoPqRsTuVwXyZ"),
            ("sk-ant-api03-aBcDeFgHiJkLmNoPqRsT", "key sk-ant-api03-aBcDeFgHiJkLmNoPqRsT"),
            ("ghp_aBcDeFgHiJkLmNoPqRsTuVwX", "clone with ghp_aBcDeFgHiJkLmNoPqRsTuVwX"),
            ("s3cr3tpassw0rd", "git clone https://me:s3cr3tpassw0rd@github.com/x/y"),
            ("hunter2-but-longer", "PASSWORD=hunter2-but-longer"),
            ("aB3dE5gH7jK9mN1p", '"api_key": "aB3dE5gH7jK9mN1p"'),
            ("dXNlcjpwYXNzd29yZA==", "Authorization: Basic dXNlcjpwYXNzd29yZA=="),
            ("lowercase-bearer-token", "authorization: bearer lowercase-bearer-token"),
        ]:
            hidden, count = redact.text(line)
            self.assertNotIn(secret, hidden, line)
            self.assertGreaterEqual(count, 1, line)

    def test_a_private_key_cut_by_the_tail_is_hidden(self):
        start = "MIIEvQIBADANBgkqhkiG9w0BAQEFAASC\nAoIBAQC7VJTUt9Us8cKjMzEfYyjiWA4R\n-----END PRIVATE KEY-----\nnext line"
        hidden, _ = redact.text(start)
        self.assertEqual(hidden, "<hidden>\nnext line")
        end = "before\n-----BEGIN PRIVATE KEY-----\nMIIEvQIBADANBgkqhkiG9w0BAQEFAASC"
        self.assertEqual(redact.text(end)[0], "before\n<hidden>")

    def test_what_is_no_secret_stays(self):
        for line in ["sha256 9f2c1e0123456789abcdef0123456789abcdef0123456789abcdef0123456789",
                     "max_tokens=512", "Traceback (most recent call last):", "<hidden> stays <hidden>"]:
            self.assertEqual(redact.text(line), (line, 0), line)

    def test_hiding_twice_finds_nothing_new(self):
        once, count = redact.text(LOG, [TOKEN])
        self.assertEqual(redact.text(once, [TOKEN]), (once, 0))
