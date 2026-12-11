# SPDX-License-Identifier: Apache-2.0

"""Two downloads of one object into one path at once (the ranks of a job on
one machine restoring a checkpoint to the path they share) both end with the
file whole: each goes by its own partial file, as an upload does, so neither
moves or deletes the other's on its way."""

import os
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from zenthros.core import storage


class TwoDownloadsIntoOnePathTest(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.folder, True)
        self.path = os.path.join(self.folder, "model.pt")

    def _check(self, store, uri):
        store.get_file(uri, self.path)
        self.assertEqual(Path(self.path).read_bytes(), b"weights")
        self.assertEqual(os.listdir(self.folder), ["model.pt"], "a partial file stayed")

    def test_a_bucket_download(self):
        store = storage.S3BlobStore(client=object())
        nested = []

        class Transfer:
            def download_file(self, bucket, key, filename):
                Path(filename).write_bytes(b"weights")
                if not nested:
                    # The other rank's download starts and ends meanwhile.
                    nested.append(filename)
                    store.get_file("s3://b/ckpt/model.pt", os.path.join(os.path.dirname(filename), "model.pt"))

        with mock.patch.object(store, "_transfer", return_value=Transfer()):
            self._check(store, "s3://b/ckpt/model.pt")
        self.assertEqual(len(nested), 1)

    def test_a_local_store(self):
        root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, root, True)
        store = storage.FileBlobStore(root)
        store.put("s3://b/ckpt/model.pt", b"weights")
        copy, nested = shutil.copyfile, []

        def copyfile(source, partial):
            copy(source, partial)
            if not nested:
                nested.append(partial)
                store.get_file("s3://b/ckpt/model.pt", self.path)

        with mock.patch.object(shutil, "copyfile", side_effect=copyfile):
            self._check(store, "s3://b/ckpt/model.pt")
        self.assertEqual(len(nested), 1)


if __name__ == "__main__":
    unittest.main()
