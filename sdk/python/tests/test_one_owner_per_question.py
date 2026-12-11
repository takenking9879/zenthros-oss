# SPDX-License-Identifier: Apache-2.0

"""Each question the SDK asks of a value has one function that answers it;
every other module asks that function (AGENTS.md, the robustness rules: one
fact, one owner; errors classified only by the one table). This reads the
shipped code and fails on a question answered by hand outside its owner:

- what kind of store a URI is (s3://, gs://, file://): core/storage.py
  (kind_of, is_bucket, local_path);
- whether a URI is under a root (the root, or the root then "/"):
  core/storage.py (under);
- where a file is written until it is whole: core/storage.py (partial_path),
  its own for each write;
- what an HTTP refusal is (its status): errors.transient_status and
  jobs/http.py (refusal);
- which client reaches a job or a place, whether one goes through the hub,
  and which store a call uses: remote/options.py (client_of_job,
  client_for, through_hub, store_of);
- a file of a secret, written for its owner only: config.write_private;
- a job's phase by its name: the constants of jobs/handle.py;
- a package's canonical name: remote/bundle.py (canonical_name);
- whether a value is plain JSON: contracts.plain_json.

Each exception is a site where the same text answers another question,
with that reason."""

import ast
import re
import unittest
from pathlib import Path

PACKAGE = Path(__file__).resolve().parents[1] / "zenthros"

# (rule, the pattern of an answer by hand, its owners, {file: why that site asks another question}).
RULES = {
    "the kind of a store": (
        r"""["'](s3|gs|file)://["']""",
        ("zenthros/core/storage.py",), {}),
    "under a root": (
        r"""startswith\([^()]*(\.rstrip\(["']/["']\))?\s*\+\s*["']/["']\)""",
        ("zenthros/core/storage.py",),
        {"zenthros/registry.py": "an image's repository under its registry's host, not a URI under a root"}),
    "where a file is written until it is whole": (
        r"""\.part["']""",
        ("zenthros/core/storage.py",), {}),
    "what an HTTP refusal is": (
        r"""(==|!=|\bin|\bnot in)\s*\(?\s*([0-9]{3}\s*,\s*)*[45][0-9]{2}\b""",
        ("zenthros/errors.py", "zenthros/jobs/http.py"),
        {"zenthros/registry.py": "a container registry's token handshake (401 asks for a token), not the hub's answer",
         "zenthros/userstore.py": "Google IAM's answer while a key's account is made (404, 409: there already)",
         "zenthros/core/storage.py": "a bucket's own 'not found', which storage says once per store"}),
    "the client of a job or a place": (
        r"local_client_of\([^)]*\)\s+or\s+job_client|local_client\(\)\s+if\s+.*\s+else\s+job_client"
        r"|isinstance\([^)]*HTTPJobClient\)|settings\(\)\.store\s+or|current\.store\s+or",
        ("zenthros/remote/options.py",), {}),
    "a file of a secret": (
        r"0o600|O_CREAT",
        ("zenthros/config.py",), {}),
    "a phase by its name": (
        r"""["'](Queued|Pending|Running|Succeeded|Failed|Cancelled)["']""",
        ("zenthros/jobs/handle.py",), {}),
    "a package's canonical name": (
        r"""re\.sub\(r?["']\[-_\.?\]\+""",
        ("zenthros/remote/bundle.py",), {}),
    "whether a value is plain JSON": (
        r"def _?(plain_json|is_json)\(",
        ("zenthros/contracts.py",), {}),
}


def answered_by_hand(pattern, owners, exceptions, package=PACKAGE):
    found = []
    for path in sorted(package.rglob("*.py")):
        rel = "zenthros/" + path.relative_to(package).as_posix()
        if rel in owners or rel in exceptions:
            continue
        for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            if not line.lstrip().startswith("#") and re.search(pattern, line):
                found.append(f"{rel}:{number}: {line.strip()}")
    return found


class OneOwnerTest(unittest.TestCase):
    maxDiff = None

    def test_each_question_is_asked_of_its_owner(self):
        for rule, (pattern, owners, exceptions) in RULES.items():
            with self.subTest(rule=rule):
                for where in (*owners, *exceptions):
                    self.assertTrue((PACKAGE.parent / where).is_file(), f"{rule}: {where} is no file of the package")
                self.assertTrue(all(why for why in exceptions.values()), f"{rule}: an exception without its reason")
                self.assertEqual(answered_by_hand(pattern, owners, exceptions), [], f"{rule}: answer it by its owner")

    def test_each_rule_finds_an_answer_by_hand(self):
        # The patterns themselves: each finds the hand-written answer it is for.
        samples = {
            "the kind of a store": 'if uri.startswith(("s3://", "gs://")):',
            "under a root": 'if uri.startswith(root.rstrip("/") + "/"):',
            "where a file is written until it is whole": 'partial = f"{path}.part"',
            "what an HTTP refusal is": "if err.status in (404, 409):",
            "the client of a job or a place": "client = local_client_of(name) or job_client(current)",
            "a file of a secret": "os.open(path, os.O_WRONLY | os.O_CREAT, 0o600)",
            "a phase by its name": 'if phase == "Failed":',
            "a package's canonical name": 'return re.sub(r"[-_.]+", "-", name).lower()',
            "whether a value is plain JSON": "def _is_json(value):",
        }
        self.assertEqual(set(samples), set(RULES))
        for rule, line in samples.items():
            with self.subTest(rule=rule):
                self.assertRegex(line, RULES[rule][0])
        for fine in ('if status >= 400:', 'store_for("s3://b/x")', 'return under(uri, root)'):
            with self.subTest(fine=fine):
                self.assertFalse(any(re.search(pattern, fine) for pattern, _, _ in RULES.values()), fine)

    def test_what_the_call_takes_of_its_format_is_read(self):
        # remote/call.py takes the call's format from callformat, and others
        # read parts of it as call.X: a name nobody reads is dead.
        call = PACKAGE / "remote" / "call.py"
        tree = ast.parse(call.read_text(encoding="utf-8"))
        taken = next(node for node in tree.body
                     if isinstance(node, ast.ImportFrom) and node.module == "zenthros.remote.callformat")
        used = {node.id for node in ast.walk(tree) if isinstance(node, ast.Name)}
        readers = [path.read_text(encoding="utf-8") for root in ("zenthros", "tests", "examples", "scripts")
                   for path in (PACKAGE.parent / root).rglob("*.py")
                   if path != call and not any(part.startswith(".") for part in path.parts)]
        readers = [text for text in readers if re.search(r"remote\.call\b|remote import .*\bcall\b", text)]
        dead = [alias.name for alias in taken.names if alias.name not in used and
                not any(re.search(rf"\b(call|remote_call)\.{alias.name}\b|^\s+{alias.name},$|import [^\n]*\b{alias.name}\b",
                                  text, re.M) for text in readers)]
        self.assertEqual(dead, [])


if __name__ == "__main__":
    unittest.main()
