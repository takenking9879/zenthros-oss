# SPDX-License-Identifier: Apache-2.0

"""A file:// URI is a reference to a file here, for Pipeline.plan's row of
an upstream= as for reach.is_reference, contracts' reader and the cache's
identity: an existing file:// file is there."""

import os
import tempfile
import unittest

from zenthros import pipeline


class _Step:
    name = "train"

    def contract(self, which):
        return None


class FileURIUpstreamTest(unittest.TestCase):
    def test_an_existing_file_uri_is_there(self):
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, "features.parquet")
            open(path, "wb").close()
            row = pipeline._given_row("features", "file://" + path, _Step())
            self.assertEqual(row.problems, [])
            self.assertNotEqual(row.available, "it is not there")
            gone = pipeline._given_row("features", "file://" + path + ".gone", _Step())
            self.assertEqual(gone.available, "it is not there")


if __name__ == "__main__":
    unittest.main()
