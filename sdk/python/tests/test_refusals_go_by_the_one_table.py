# SPDX-License-Identifier: Apache-2.0

"""Whether an HTTP answer is asked again is errors.transient_status's, the
table both sides share (operator/pkg/jobcli/testdata/wire.json); what it is
called, jobs.http's refusal. Every reader of an HTTP answer goes by them:
the job client, signin (the hub's version, a sign-up) and PresignedBlobStore
(a store through the hub's signed URLs). A final answer is never a
TransientError, and a transient one always is."""

import io
import json
import types
import unittest
import urllib.error
import urllib.parse
from unittest import mock

from zenthros import errors, signin
from zenthros.jobs.http import PresignedBlobStore
from zenthros.jobs.hubconn import Hub

FINAL = (400, 403, 404, 409, 413, 501)
TRANSIENT = (502, 503, 504)
SIGNED = "https://bucket.example/k?X-Amz-Signature=abc"


def _answered(code, url="https://hub.example/v1/version"):
    body = json.dumps({"kind": "Status", "message": f"answered {code}", "code": code}).encode()
    return mock.patch("urllib.request.urlopen",
                      side_effect=urllib.error.HTTPError(url, code, "no", {}, io.BytesIO(body)))


class SigninTest(unittest.TestCase):
    def test_the_table_says_which_answer_is_asked_again(self):
        self.assertFalse(any(errors.transient_status(code) for code in FINAL))
        self.assertTrue(all(errors.transient_status(code) for code in TRANSIENT))

    def test_hub_version_takes_each_answer_by_the_table(self):
        for code in FINAL + TRANSIENT:
            with self.subTest(code=code), _answered(code), self.assertRaises(errors.ZenthrosError) as caught:
                signin.hub_version("https://hub.example")
            self.assertEqual(isinstance(caught.exception, errors.TransientError), errors.transient_status(code))
            self.assertIn(f"answered {code}", str(caught.exception))

    def test_exchange_takes_each_answer_by_the_table(self):
        for code in FINAL + TRANSIENT:
            with self.subTest(code=code), _answered(code), self.assertRaises(errors.ZenthrosError) as caught:
                signin.exchange("https://hub.example", "id-token", "v1")
            self.assertEqual(isinstance(caught.exception, errors.TransientError), errors.transient_status(code))


class _Client:
    timeout = 5

    def presign(self, uri, method, after="", size=None):
        return {"url": SIGNED, "method": method}


def _store_answers(code):
    return mock.patch.object(Hub, "request", return_value=types.SimpleNamespace(status=code, reason="no", read=lambda: b""))


class PresignedStoreTest(unittest.TestCase):
    def test_each_answer_of_the_store_is_taken_by_the_table(self):
        for code in (400, 403, 413) + TRANSIENT:
            with self.subTest(code=code), _store_answers(code):
                with self.assertRaises(errors.ZenthrosError) as caught:
                    PresignedBlobStore(_Client()).get("s3://calls/w/x/result.pkl")
                self.assertEqual(isinstance(caught.exception, errors.TransientError), errors.transient_status(code))
                self.assertNotIn("X-Amz-Signature", str(caught.exception))

    def test_a_store_this_computer_cannot_reach_is_named(self):
        """It said "Connection refused" under a hundred lines of the
        library's, and not whose."""
        with mock.patch.object(Hub, "request", side_effect=ConnectionRefusedError(111, "refused")), \
                self.assertRaises(errors.TransientError) as caught:
            PresignedBlobStore(_Client()).put("s3://calls/w/x/code.tar.gz", b"x")
        self.assertIn(f"cannot reach {urllib.parse.urlsplit(SIGNED).netloc}", str(caught.exception))
        self.assertNotIn("X-Amz-Signature", str(caught.exception))
        self.assertTrue(caught.exception.__suppress_context__)

    def test_an_object_that_is_not_there_is_not_found(self):
        with _store_answers(404), self.assertRaises(FileNotFoundError):
            PresignedBlobStore(_Client()).get("s3://calls/w/x/result.pkl")


if __name__ == "__main__":
    unittest.main()
