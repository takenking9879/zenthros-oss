# SPDX-License-Identifier: Apache-2.0

"""A file into or out of FileBlobStore (a local job's store, on="local", a
local root) is copied in pieces, as S3, GCS and the hub's signed URLs stream
it: a 256 MiB checkpoint never sits whole in the process's memory."""

import os
import tempfile
import tracemalloc
import unittest

from zenthros.core.storage import FileBlobStore

SIZE = 32 << 20


class LocalCopyTest(unittest.TestCase):
    def test_put_file_and_get_file_hold_no_whole_file(self):
        with tempfile.TemporaryDirectory() as folder:
            source = os.path.join(folder, "weights.bin")
            with open(source, "wb") as fh:
                fh.truncate(SIZE)
            store = FileBlobStore(root=os.path.join(folder, "root"))
            for step in ("put_file", "get_file"):
                with self.subTest(step=step):
                    tracemalloc.start()
                    try:
                        if step == "put_file":
                            store.put_file("s3://b/ckpt/weights.bin", source)
                        else:
                            store.get_file("s3://b/ckpt/weights.bin", os.path.join(folder, "back.bin"))
                        peak = tracemalloc.get_traced_memory()[1]
                    finally:
                        tracemalloc.stop()
                    self.assertLess(peak, SIZE // 4, f"{step} held {peak >> 20} MiB for a {SIZE >> 20} MiB file")
            self.assertEqual(os.path.getsize(os.path.join(folder, "back.bin")), SIZE)
            self.assertEqual(sorted(os.listdir(folder)), ["back.bin", "root", "weights.bin"], "a partial file stayed")


if __name__ == "__main__":
    unittest.main()
