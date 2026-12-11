# SPDX-License-Identifier: Apache-2.0

"""zenthros.offers(): what the Workspace's templates' machines cost, as the hub
answers it (GET /offers): the filters a person gives as run() takes them,
the hub's query, the table, --json and the MCP tool."""

import io
import json
import unittest
from unittest import mock

from zenthros import cli, mcp, offerlist, tools
from zenthros.jobs.http import HTTPJobClient

ANSWER = {
    "offers": [
        {"template": "aws-spot", "provider": "aws", "region": "us-east-2", "zone": "us-east-2a", "instanceType": "c6i.xlarge",
         "purchase": "Spot", "vcpu": 4, "memoryMiB": 8192, "hourlyRate": 0.061, "currency": "USD",
         "observedAt": "2026-12-10T10:00:00Z"},
        {"template": "aws-spot", "provider": "aws", "region": "us-east-2", "zone": "us-east-2a", "instanceType": "g5.xlarge",
         "purchase": "Spot", "vcpu": 4, "memoryMiB": 16384, "gpuModel": "A10G", "gpuCount": 1, "hourlyRate": 0.4,
         "currency": "USD", "observedAt": "2026-12-10T10:00:00Z", "capacity": "Avoid"},
        {"template": "vast-us", "provider": "vastai", "region": "US", "instanceType": "gpu-1-RTX_3060", "purchase": "OnDemand",
         "hourlyRate": 1.25, "currency": "USD", "observedAt": "2026-12-10T10:00:00Z"},
    ],
    "more": 4, "catalog": "Stale", "generatedAt": "2026-12-10T09:00:00Z",
}


class Hub:
    """The hub's client: what offers() asked, and the sample answer."""

    def __init__(self):
        self.asked = []

    def offers(self, **query):
        self.asked.append(query)
        return json.loads(json.dumps(ANSWER))


class OffersTest(unittest.TestCase):
    def setUp(self):
        self.hub = Hub()
        patcher = mock.patch("zenthros.remote.options.hub_client", return_value=self.hub)
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_the_filters_are_what_run_takes(self):
        offerlist.offers("aws-spot", cpu="8", memory="32Gi", gpu="A10G", max_usd_h=1.5, spot=True, limit=5)
        offerlist.offers(cpu="500m", memory=12, gpu=2, spot=False)
        offerlist.offers()
        # A count as text is a count, as the command line and an agent give it.
        offerlist.offers(gpu="2")
        self.assertEqual(self.hub.asked, [
            {"template": "aws-spot", "gpu": "A10G", "gpus": None, "cpus": 8, "memory": 32.0, "maxUsdH": 1.5, "spot": True, "limit": 5},
            {"template": None, "gpu": None, "gpus": 2, "cpus": 1, "memory": 12.0, "maxUsdH": None, "spot": False, "limit": 20},
            {"template": None, "gpu": None, "gpus": None, "cpus": None, "memory": None, "maxUsdH": None, "spot": None, "limit": 20},
            {"template": None, "gpu": None, "gpus": 2, "cpus": None, "memory": None, "maxUsdH": None, "spot": None, "limit": 20},
        ])

    def test_the_table_says_each_offer_and_what_was_left_out(self):
        found = offerlist.offers()
        self.assertEqual((len(found), found.more, found.catalog), (3, 4, "Stale"))
        lines = str(found).splitlines()
        self.assertEqual(lines[0].split(), offerlist.COLUMNS)
        self.assertEqual(lines[1].split(), ["aws-spot", "c6i.xlarge", "4", "8", "-", "us-east-2/us-east-2a", "spot", "0.061"])
        self.assertIn("1× A10G", lines[2])
        self.assertIn("0.4 (scarce)", lines[2])
        self.assertEqual(lines[3].split()[-3:], ["US", "on-demand", "1.25"])
        self.assertIn("4 more", lines[4])
        self.assertIn("catalog is stale", lines[5])
        self.assertIn("<table>", found._repr_html_())
        self.assertEqual(found[1].gpu_model, "A10G")
        self.assertEqual(found[1].memory_gib, 16)

    def test_json_and_the_agents_tool_say_the_same_and_say_only_what_there_is(self):
        out = io.StringIO()
        self.assertEqual(cli.main(["offers", "aws-spot", "--gpu", "2", "--on-demand", "--max-usd-h", "1", "--json"], out=out), 0)
        answer = json.loads(out.getvalue())
        self.assertEqual(self.hub.asked[-1], {"template": "aws-spot", "gpu": None, "gpus": 2, "cpus": None, "memory": None,
                                              "maxUsdH": 1.0, "spot": False, "limit": 20})
        self.assertEqual(answer["offers"][2], {"template": "vast-us", "provider": "vastai", "region": "US",
                                               "instance_type": "gpu-1-RTX_3060", "purchase": "OnDemand", "usd_h": 1.25,
                                               "currency": "USD", "observed_at": "2026-12-10T10:00:00Z"})
        self.assertEqual((answer["more"], answer["catalog"]), (4, "Stale"))
        self.assertEqual(mcp._call("offers", {"gpu": "A10G", "spot": True}, "s"), tools.offers(gpu="A10G", spot=True))
        self.assertEqual(self.hub.asked[-1]["gpu"], "A10G")
        tool = next(t for t in mcp.TOOLS if t["name"] == "offers")
        self.assertTrue(tool["annotations"]["readOnlyHint"])
        self.assertEqual(set(tool["inputSchema"]["properties"]),
                         {"template", "cpu", "memory", "gpu", "max_usd_h", "spot", "limit"})
        out = io.StringIO()
        cli.main(["offers", "--spot"], out=out)
        self.assertTrue(out.getvalue().startswith("TEMPLATE"))
        self.assertIs(self.hub.asked[-1]["spot"], True)

    def test_no_offers_says_why(self):
        self.hub.offers = lambda **query: {"offers": [], "catalog": "Fresh", "generatedAt": "2026-12-10T09:00:00Z"}
        self.assertIn("No offers", str(offerlist.offers(gpu="H100")))

    def test_an_empty_catalog_names_no_time(self):
        self.hub.offers = lambda **query: {"offers": [], "catalog": "Empty"}
        self.assertTrue(str(offerlist.offers()).endswith("The hub's catalog is empty: prices may have moved."))


class QueryTest(unittest.TestCase):
    def test_the_client_asks_only_what_was_given_in_the_hubs_words(self):
        client = HTTPJobClient("http://api.test", "risk", "bob")
        with mock.patch.object(client, "_json", return_value={"offers": []}) as asked:
            client.offers(template="gpu", gpu=None, spot=True, memory=32.0, limit=20)
            client.offers(gpu=None)
        self.assertEqual(asked.call_args_list[0], mock.call("GET", "/offers", query={"template": "gpu", "spot": "true",
                                                                                    "memory": "32.0", "limit": "20"}))
        self.assertEqual(asked.call_args_list[1], mock.call("GET", "/offers", query=None))


if __name__ == "__main__":
    unittest.main()
