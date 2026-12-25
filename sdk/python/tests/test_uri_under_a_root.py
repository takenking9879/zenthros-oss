# SPDX-License-Identifier: Apache-2.0

"""Store questions have one owner, core/storage.py: what kind a URI is
(kind_of, is_bucket), the path here a file:// URI or a path names
(local_path), and whether a URI is under a root (under: the root itself, or
the root then "/"). A sibling folder that starts with the same letters
(s3://b/cache-old beside s3://b/cache) is not under it, so it is never read
with the root's store, whose credentials or signer may reach only that
root."""

import unittest
from unittest import mock

from zenthros import cache
from zenthros.core import storage


class StoreQuestionsTest(unittest.TestCase):
    def test_under_a_root(self):
        for uri, root, under in (("s3://b/cache", "s3://b/cache", True), ("s3://b/cache/", "s3://b/cache", True),
                                 ("s3://b/cache/r.pkl", "s3://b/cache/", True),
                                 ("s3://b/cache-old/r.pkl", "s3://b/cache", False),
                                 ("s3://b/cache", "", False), ("", "s3://b", False)):
            with self.subTest(uri=uri, root=root):
                self.assertIs(storage.under(uri, root), under)

    def test_the_kind_of_a_uri(self):
        for uri, kind in (("s3://b/k", storage.S3), ("gs://b/k", storage.GCS), ("file:///tmp/x", storage.FILE),
                          ("/tmp/x", storage.PATH), ("x.csv", storage.PATH), (f"{storage.CARRIED_ROOT}/a/b", storage.CARRIED),
                          ("https://h/x", "https")):
            with self.subTest(uri=uri):
                self.assertEqual(storage.kind_of(uri), kind)
                self.assertIs(storage.is_bucket(uri), kind in storage.BUCKETS)

    def test_the_path_here(self):
        self.assertEqual(storage.local_path("file:///tmp/x"), "/tmp/x")
        self.assertEqual(storage.local_path("/tmp/x"), "/tmp/x")
        self.assertIsNone(storage.local_path("s3://b/x"))

    def test_a_sibling_folder_with_the_same_start_is_not_the_homes(self):
        home = cache.Home(root="s3://b/cache", store=object())
        other = object()
        with mock.patch.object(cache, "_stores_for", return_value=other):
            self.assertIs(cache._store_of(home, "s3://b/cache/r.pkl"), home.store)
            self.assertIs(cache._store_of(home, "s3://b/cache-old/r.pkl"), other)


if __name__ == "__main__":
    unittest.main()
