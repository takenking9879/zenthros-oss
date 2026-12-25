# SPDX-License-Identifier: Apache-2.0

"""zenthros.offers(): what the Workspace's templates' machines cost, as the hub
answers it (GET /offers): the filters a person gives as run() takes them,
the hub's query, the table, --json and the MCP tool."""

import io
import json
import unittest
from unittest import mock

from zenthros import cli, errors, mcp, offerlist, tools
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
        offerlist.offers("aws-spot", region="us-east-2", cpu="8", memory="32Gi", gpu="A10G", max_usd_h=1.5, spot=True, limit=5)
        offerlist.offers(cpu="500m", memory=12, gpu=2, spot=False)
        offerlist.offers()
        # A count as text is a count, as the command line and an agent give it.
        offerlist.offers(gpu="2")
        self.assertEqual(self.hub.asked, [
            {"template": "aws-spot", "region": "us-east-2", "gpu": "A10G", "gpus": None, "cpus": 8, "memory": 32.0, "maxUsdH": 1.5, "spot": True,
             "limit": 5},
            {"template": None, "region": None, "gpu": None, "gpus": 2, "cpus": 1, "memory": 12.0, "maxUsdH": None, "spot": False, "limit": 20},
            {"template": None, "region": None, "gpu": None, "gpus": None, "cpus": None, "memory": None, "maxUsdH": None, "spot": None, "limit": 20},
            {"template": None, "region": None, "gpu": None, "gpus": 2, "cpus": None, "memory": None, "maxUsdH": None, "spot": None, "limit": 20},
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
        self.assertEqual(cli.main(["offers", "aws-spot", "--region", "us-east-2", "--gpu", "2", "--on-demand", "--max-usd-h", "1", "--json"], out=out), 0)
        answer = json.loads(out.getvalue())
        self.assertEqual(self.hub.asked[-1], {"template": "aws-spot", "region": "us-east-2", "gpu": None, "gpus": 2, "cpus": None,
                                              "memory": None, "maxUsdH": 1.0, "spot": False, "limit": 20})
        self.assertEqual(answer["offers"][2], {"template": "vast-us", "provider": "vastai", "region": "US",
                                               "instance_type": "gpu-1-RTX_3060", "purchase": "OnDemand", "usd_h": 1.25,
                                               "currency": "USD", "observed_at": "2026-12-10T10:00:00Z"})
        self.assertEqual((answer["more"], answer["catalog"]), (4, "Stale"))
        self.assertEqual(mcp._call("offers", {"gpu": "A10G", "spot": True}, "s"), tools.offers(gpu="A10G", spot=True))
        self.assertEqual(self.hub.asked[-1]["gpu"], "A10G")
        tool = next(t for t in mcp.TOOLS if t["name"] == "offers")
        self.assertTrue(tool["annotations"]["readOnlyHint"])
        self.assertEqual(set(tool["inputSchema"]["properties"]),
                         {"template", "region", "cpu", "memory", "gpu", "max_usd_h", "spot", "limit", "live", "min_down_mbps",
                          "min_up_mbps", "download_gb", "upload_gb", "hours"})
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


LIVE = {
    "offers": [
        {"template": "video", "provider": "vastai", "region": "CA", "instanceType": "gpu-1-RTX_5090", "purchase": "OnDemand", "vcpu": 16,
         "memoryMiB": 98304, "gpuModel": "RTX 5090", "gpuCount": 1, "hourlyRate": 0.583, "currency": "USD",
         "observedAt": "2026-12-23T10:00:00Z",
         "host": {"id": "502", "machine": "7", "place": "Ontario, CA", "gpuMemoryMiB": 32768, "gpuScore": 210.5, "cuda": 13.0,
                  "reliability": 0.99, "diskGB": 800, "diskMBps": 3000, "downloadMbps": 2272, "uploadMbps": 2216,
                  "downloadPerGB": 0.0026, "uploadPerGB": 0.0026, "transferMinutes": 5.03, "trafficUsd": 0.156, "sessionUsd": 0.788}},
        {"template": "", "provider": "vastai", "region": "JP", "instanceType": "gpu-1-RTX_5090", "purchase": "OnDemand", "vcpu": 8,
         "memoryMiB": 65536, "gpuModel": "RTX 5090", "gpuCount": 1, "hourlyRate": 0.527, "currency": "USD",
         "observedAt": "2026-12-23T10:00:00Z",
         "host": {"id": "501", "downloadMbps": 506, "uploadMbps": 310, "downloadPerGB": 0, "uploadPerGB": 0, "transferMinutes": 22.6,
                  "sessionUsd": 0.725}},
    ],
    "more": 3, "catalog": "Live", "generatedAt": "2026-12-23T10:00:00Z",
}


class LiveOffersTest(unittest.TestCase):
    def setUp(self):
        self.hub = Hub()
        self.hub.offers = lambda **query: self.hub.asked.append(query) or json.loads(json.dumps(LIVE))
        patcher = mock.patch("zenthros.remote.options.hub_client", return_value=self.hub)
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_a_live_search_says_each_host_and_what_its_session_costs(self):
        found = offerlist.offers("video", live=True, gpu="RTX 5090", download_gb=60, min_down_mbps=500, hours=2)
        self.assertEqual(self.hub.asked, [{"template": "video", "region": None, "gpu": "RTX 5090", "gpus": None, "cpus": None, "memory": None,
                                           "maxUsdH": None, "spot": None, "limit": 20, "live": True, "minDownMbps": 500,
                                           "minUpMbps": None, "downloadGB": 60, "uploadGB": None, "hours": 2}])
        lines = str(found).splitlines()
        self.assertEqual(lines[0].split(), " ".join(offerlist.LIVE_COLUMNS + offerlist.MOVES_COLUMNS).split())
        for says in ("video", "RTX 5090", "Ontario, CA", "2272 Mbps", "2216 Mbps", "0.583", "5 min", "0.156", "0.788"):
            self.assertIn(says, lines[1])
        self.assertTrue(lines[2].startswith("-"), "no template of the Workspace may rent it")
        self.assertIn("3 more", lines[3])
        self.assertEqual(len(lines), 4, "a live answer has no catalog to be stale")
        self.assertIn("2272 Mbps", found._repr_html_())
        self.assertEqual((found[0].host.download_mbps, found[0].host.gpu_memory_gib, found[1].host.traffic_usd), (2272, 32, 0))
        self.assertEqual(found[0].to_dict()["host"]["session_usd"], 0.788)

    def test_a_live_search_says_the_machines_of_every_provider(self):
        # A provider that says how many are left and no network; and one that
        # answers its price list, whose machines are nobody's host.
        self.hub.offers = lambda **query: {"catalog": "Live", "generatedAt": "2026-12-23T10:00:00Z", "offers": [
            {"template": "pod", "provider": "runpod", "region": "EU-RO-1", "instanceType": "gpu-1-RTX_4090", "purchase": "OnDemand",
             "vcpu": 6, "memoryMiB": 41984, "gpuModel": "RTX 4090", "gpuCount": 1, "hourlyRate": 0.69, "currency": "USD",
             "observedAt": "2026-12-23T10:00:00Z",
             "host": {"id": "EU-RO-1", "country": "RO", "place": "EU-RO-1", "stock": "HIGH", "downloadMbps": 0, "uploadMbps": 0,
                      "downloadPerGB": 0, "uploadPerGB": 0, "sessionUsd": 0.69}},
            {"template": "aws-spot", "provider": "aws", "region": "us-east-2", "zone": "us-east-2a", "instanceType": "c6i.xlarge",
             "purchase": "OnDemand", "vcpu": 4, "memoryMiB": 8192, "hourlyRate": 0.17, "currency": "USD",
             "observedAt": "2026-12-23T10:00:00Z"}]}
        found = offerlist.offers(live=True)
        lines = [line.split() for line in str(found).splitlines()]
        self.assertEqual(lines[0], offerlist.LIVE_COLUMNS)
        self.assertEqual(lines[1], ["pod", "1×", "RTX", "4090", "6", "41", "-", "EU-RO-1", "-", "-", "0.69"])
        self.assertEqual(lines[2], ["aws-spot", "c6i.xlarge", "4", "8", "-", "us-east-2/us-east-2a", "-", "-", "0.17"])
        self.assertEqual((found[0].host.country, found[0].host.stock, found[1].host), ("RO", "HIGH", None))
        self.assertEqual(found.to_dict()["offers"][0]["host"]["stock"], "HIGH")
        self.assertNotIn("host", found.to_dict()["offers"][1])

    def test_a_provider_that_did_not_answer_is_named(self):
        self.hub.offers = lambda **query: {**json.loads(json.dumps(LIVE)), "unanswered": ["runpod"]}
        found = offerlist.offers(live=True)
        self.assertIn("did not answer: RunPod", str(found).splitlines()[-1])
        self.assertEqual((len(found), found.to_dict()["unanswered"]), (2, ["runpod"]))

    def test_the_network_and_the_traffic_need_a_live_search(self):
        for asked in ({"min_down_mbps": 500}, {"min_up_mbps": 5}, {"download_gb": 60}, {"upload_gb": 1}, {"hours": 2}):
            with self.assertRaises(errors.ValidationError) as caught:
                offerlist.offers(**asked)
            self.assertIn("live=True", str(caught.exception))
        self.assertEqual(self.hub.asked, [])

    def test_the_command_line_and_the_agents_tool_ask_the_same(self):
        out = io.StringIO()
        self.assertEqual(cli.main(["offers", "--live", "--gpu", "RTX 5090", "--download-gb", "60", "--min-up-mbps", "100", "--json"], out=out), 0)
        asked = self.hub.asked[-1]
        self.assertEqual((asked["live"], asked["downloadGB"], asked["minUpMbps"], asked["template"]), (True, 60.0, 100.0, None))
        self.assertEqual(json.loads(out.getvalue())["offers"][0]["host"]["transfer_minutes"], 5.03)
        mcp._call("offers", {"gpu": "RTX 5090", "live": True, "download_gb": 60}, "s")
        self.assertEqual((self.hub.asked[-1]["live"], self.hub.asked[-1]["downloadGB"]), (True, 60))

    def test_no_host_says_so(self):
        self.hub.offers = lambda **query: {"offers": [], "catalog": "Live", "generatedAt": "2026-12-23T10:00:00Z"}
        self.assertEqual(str(offerlist.offers(live=True, gpu="H100")), "Nothing for rent now has all that.")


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
