# SPDX-License-Identifier: Apache-2.0

"""zenthros account: the Workspace's own account with a provider. A key is
asked for unseen, goes in a request's body and is printed nowhere; an account
given by its ID says what its owner runs there, and waits for it; what the
hub says of the account is said as it is; create and its dry run say who
pays."""
import io
import json
from unittest import mock

import zenthros
from zenthros import accountlist, cli, errors, machines

from test_targets import Targets, answer

KEY = "a-key-of-mine"
ROW = {"provider": "vastai", "name": "risk-vastai-0123456789", "accountId": "4242", "state": "Ready", "own": True, "machines": []}
ACCOUNTS = "/v1/workspaces/risk/accounts"
SETUP = "aws cloudformation deploy --stack-name zenthros"
MINE = {"provider": "aws", "name": "risk-aws-0123456789", "accountId": "111122223333", "state": "NeedsSetup", "setup": SETUP,
        "reason": "ReadAccount: the role is not there yet", "own": True, "machines": []}
PROVIDERS = [{"name": "aws", "asks": "accountId", "id": "your AWS account's 12 digits"}, {"name": "vastai", "asks": "key"}]
TEMPLATE = {"name": "gpu", "type": "Template", "status": "Available", "available": 1, "milliCPU": 8000, "memoryBytes": 1 << 35,
            "capacityFrom": "catalog", "provider": "vastai", "region": "any", "purchasingMode": "OnDemand", "limit": 1,
            "price": {"hourlyRate": 0.6, "currency": "USD"}}


class AccountsTest(Targets):
    def setUp(self):
        super().setUp()
        self.says([])
        for wait in ("POLL_SECONDS", "SETUP_POLL_SECONDS"):
            patched = mock.patch.object(accountlist, wait, 0)
            patched.start()
            self.addCleanup(patched.stop)

    def says(self, *answers):
        """The rows each GET answers, the last one from then on."""
        left = list(answers)

        def listed(_body):
            rows = left.pop(0) if len(left) > 1 else left[0]
            return 200, {"accounts": rows, "providers": PROVIDERS}
        self.api.routes[("GET", ACCOUNTS)] = listed

    def sent(self):
        return [json.loads(r["body"]) for r in self.api.requests if r["method"] == "PUT"]

    def run_cli(self, *args):
        out = io.StringIO()
        code = cli.main(["account", *args], out=out)
        return code, out.getvalue()

    def test_add_asks_for_the_key_unseen_and_waits_for_the_hubs_word(self):
        self.api.routes[("PUT", ACCOUNTS + "/vastai")] = (201, dict(ROW, state="Checking"))
        self.says([], [dict(ROW, state="Checking")], [ROW])
        with mock.patch("getpass.getpass", return_value=KEY + "\n") as asked:
            code, said = self.run_cli("add", "vastai")
        self.assertEqual((code or 0, asked.call_count), (0, 1))
        self.assertIn("account 4242", said)
        self.assertIn("made and billed there", said)
        sent = [r for r in self.api.requests if r["method"] == "PUT"]
        self.assertEqual([json.loads(r["body"]) for r in sent], [{"key": KEY}])
        self.assertNotIn(KEY, said + sent[0]["path"])

    def test_a_script_gives_the_key_on_stdin_and_never_as_an_argument(self):
        self.api.routes[("PUT", ACCOUNTS + "/vastai")] = (201, ROW)
        with mock.patch("sys.stdin", io.StringIO(KEY + "\n")):
            code, said = self.run_cli("add", "vastai", "--key", "-", "--json")
        self.assertEqual(json.loads(said)["account_id"], "4242")
        code, said = self.run_cli("add", "vastai", "--key", KEY)
        self.assertEqual(code, 1)
        self.assertNotIn(KEY, said)
        self.assertEqual(len([r for r in self.api.requests if r["method"] == "PUT"]), 1)

    def test_a_key_the_provider_refuses_is_said_and_no_key_changes_nothing(self):
        self.api.routes[("PUT", ACCOUNTS + "/vastai")] = (422, {"kind": "Status", "status": "Failure", "code": 422, "reason": "Invalid",
                                                                 "message": "the key was not kept: Vast.ai refuses the key"})
        with self.assertRaisesRegex(errors.ValidationError, "Vast.ai refuses the key"):
            zenthros.add_account("vastai", KEY)
        with self.assertRaisesRegex(errors.ValidationError, "nothing changed"):
            zenthros.add_account("vastai", "  ")
        self.assertEqual(self.sent(), [{"key": KEY}])

    def test_an_account_given_by_its_id_says_what_to_run_there_and_waits_for_it(self):
        answers = [(201, dict(MINE, state="Checking", setup="")), (200, MINE), (200, dict(MINE, state="Ready", setup="", reason=""))]
        self.api.routes[("PUT", ACCOUNTS + "/aws")] = lambda _body: answers.pop(0)
        self.says([], [MINE])
        with mock.patch("getpass.getpass", side_effect=AssertionError("asked for a key")):
            code, said = self.run_cli("add", "aws", "111122223333")
        self.assertEqual(code or 0, 0, said)
        self.assertLess(said.index(SETUP), said.index("✓ aws: account 111122223333"))
        self.assertEqual(self.sent(), [{"accountId": "111122223333"}] * 3)

    def test_a_setup_the_cloud_has_not_given_yet_is_waited_for(self):
        halfway = dict(MINE, state="NotReady", setup="", reason="DescribeInstances: you are not authorized")
        answers = [(201, MINE), (200, halfway), (200, dict(MINE, state="Ready", setup="", reason=""))]
        self.api.routes[("PUT", ACCOUNTS + "/aws")] = lambda _body: answers.pop(0)
        self.says([])
        code, said = self.run_cli("add", "aws", "111122223333")
        self.assertEqual(code or 0, 0, said)
        self.assertIn("✓ aws: account 111122223333", said)

    def test_a_hub_that_cannot_say_the_setup_says_why_and_nobody_waits(self):
        self.api.routes[("PUT", ACCOUNTS + "/aws")] = (201, dict(MINE, setup="", reason="this hub cannot say the account's setup: no identity"))
        code, said = self.run_cli("add", "aws", "111122223333")
        self.assertEqual(code, 1)
        self.assertIn("no identity", said)
        self.assertNotIn("Run this", said)
        self.assertEqual(len(self.sent()), 1)

    def test_the_setup_is_answered_to_a_script_and_said_again_when_nobody_ran_it(self):
        self.api.routes[("PUT", ACCOUNTS + "/aws")] = (200, MINE)
        said = json.loads(self.run_cli("add", "aws", "111122223333", "--json")[1])
        self.assertEqual((said["status"], said["setup"]), ("needs setup", SETUP))
        with mock.patch.object(accountlist, "SETUP_SECONDS", 0):
            code, said = self.run_cli("add", "aws", "111122223333")
        self.assertEqual(code, 1)
        self.assertIn("the role is not there yet", said)
        self.assertIn("zenthros account add aws 111122223333", said.splitlines()[-1])

    def test_each_provider_is_given_what_it_asks_for_and_nothing_else_is_sent(self):
        for given, says in ((("aws", KEY), "12 digits"), (("aws",), "12 digits"), (("gcp",), "it takes one of aws, vastai")):
            with self.assertRaisesRegex(errors.ValidationError, says) as caught:
                zenthros.add_account(*given)
            self.assertNotIn(KEY, str(caught.exception))
        with self.assertRaisesRegex(errors.ValidationError, "vastai takes a key"):
            zenthros.add_account("vastai", account_id="4242")
        self.assertEqual(self.sent(), [])

    def test_an_account_kept_that_does_not_work_is_a_failure(self):
        self.api.routes[("PUT", ACCOUNTS + "/vastai")] = (200, dict(ROW, state="NotReady", reason="RentInstances: the key cannot rent"))
        with mock.patch("getpass.getpass", return_value=KEY):
            code, said = self.run_cli("add", "vastai")
        self.assertEqual(code, 1)
        self.assertIn("the key cannot rent", said)

    def test_the_table_says_whether_each_works_whose_it_is_and_what_can_be_added(self):
        self.assertIn("zenthros account add aws ACCOUNT, zenthros account add vastai", self.run_cli()[1])
        shared = {"provider": "aws", "name": "team", "state": "Ready", "own": False, "machines": ["cpu-1"]}
        self.says([shared, dict(ROW, state="NotReady", reason="ReadAccount: Vast.ai refuses the key", machines=["gpu-1"])])
        said = self.run_cli()[1]
        rows = [line.split("   ") for line in said.splitlines()]
        self.assertIn("vastai: ReadAccount: Vast.ai refuses the key", said)
        self.assertIn("Add your own: zenthros account add aws ACCOUNT", said)
        self.assertNotIn("account add vastai", said)
        self.assertTrue(any(row[0].strip() == "aws" and "the administrator's" in " ".join(row) and "cpu-1" in " ".join(row) for row in rows), said)
        self.assertTrue(any(row[0].strip() == "vastai" and "yours" in " ".join(row) and "gpu-1" in " ".join(row) for row in rows), said)
        found = zenthros.accounts()
        self.assertEqual((found.own("vastai").status, found.own("aws")), ("not ready", None))
        self.assertIn("<td", found._repr_html_())

    def test_remove_says_what_the_hub_says(self):
        self.api.routes[("DELETE", ACCOUNTS + "/vastai")] = (200, dict(ROW, state="Removing"))
        self.assertIn("removed", self.run_cli("remove", "vastai")[1])
        self.api.routes[("DELETE", ACCOUNTS + "/vastai")] = (409, {
            "kind": "Status", "status": "Failure", "code": 409, "reason": "Conflict",
            "message": "the Workspace still has machines in its vastai account (gpu-1): delete them first"})
        code, said = self.run_cli("remove", "vastai")
        self.assertEqual(code, 1)
        self.assertIn("gpu-1", said)
        self.assertEqual(self.run_cli("remove")[0], 1)

    def test_create_and_its_dry_run_say_who_pays(self):
        mine = {"account": ROW["name"], "accountId": "4242", "ownAccount": True}
        for row, pays in ((mine, "your Vast.ai account 4242"), ({"account": "team"}, "account team"), ({}, "the hub's account"),
                          ({"needsAccount": True}, "your own Vast.ai account, once you add it")):
            self.api.routes[("GET", "/v1/workspaces/risk/targets")] = answer([dict(TEMPLATE, **row)])
            self.api.routes[("GET", "/v1/workspaces/risk/spend")] = (200, {"since": "2026-11-22T00:00:00Z", "todayCents": 0, "hourlyCents": 0,
                                                                         "machines": 0, "caps": []})
            plan = machines.create("gpu", dry_run=True)
            self.assertIn(f"billed to: {pays}", repr(plan))
            self.assertEqual(plan.to_dict()["target"]["billed_to"], pays)
        made = machines._from_template(dict({"name": "gpu-1", "template": "gpu"}, **mine))
        self.assertEqual(made.to_dict()["billed_to"], "your account 4242")


if __name__ == "__main__":
    import unittest

    unittest.main()
