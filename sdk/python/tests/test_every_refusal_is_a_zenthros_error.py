# SPDX-License-Identifier: Apache-2.0

"""errors.py: "Every error the SDK raises is a ZenthrosError, and also the
built-in exception it is", so `except zenthros.ZenthrosError` catches what
Zenthros said. The refusals of public calls that are a built-in's too
(ws.backend() and ws.pool() of a name that is not there, call.logs(to=)
with tail= or follow=, files.open() of a mode it does not take) are
errors.NotFound and errors.ValidationError, which are LookupError and
ValueError as well."""

import unittest

from zenthros import errors, files, view
from zenthros.jobs.handle import JobHandle


class _Client:
    workspace = "risk"
    server = "https://hub.example"

    def backends(self):
        return []

    def pools(self):
        return []


class ZenthrosErrorTest(unittest.TestCase):
    def test_a_refusal_of_a_public_call_is_a_zenthros_error(self):
        ws = view.Workspace(_Client())
        cases = {
            "ws.backend": (lambda: ws.backend("vm-x"), LookupError),
            "ws.pool": (lambda: ws.pool("gpu"), LookupError),
            "call.logs(to=, tail=)": (lambda: JobHandle("j", _Client()).logs(tail=5, to="x.log"), ValueError),
            "files.open(mode=)": (lambda: files.open("s3://b/x", mode="a"), ValueError),
        }
        for what, (call, builtin) in cases.items():
            with self.subTest(what=what):
                with self.assertRaises(builtin) as caught:
                    call()
                self.assertIsInstance(caught.exception, errors.ZenthrosError, f"{what}: {caught.exception!r}")


if __name__ == "__main__":
    unittest.main()
