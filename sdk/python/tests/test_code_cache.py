#!/usr/bin/env python3

# SPDX-License-Identifier: Apache-2.0

"""The machine keeps the projects' code by its SHA-256: a call with the same
code unpacks it from the machine's cache and does not ask the store; and when
the runner does read or write the bucket, it does so with botocore alone
(boto3's layer cost 15-25 ms, and its client was the runner's 160 ms)."""

import hashlib
import os
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

from zenthros.core.storage import MemoryBlobStore
from zenthros.remote import bundle, envs, runner


class CountingStore(MemoryBlobStore):
    def __init__(self):
        super().__init__()
        self.reads = []

    def get(self, uri):
        self.reads.append(uri)
        return super().get(uri)


def project(files):
    """A project's tarball, as the SDK packs it, with its digest."""
    root = tempfile.mkdtemp()
    try:
        for name, text in files.items():
            with open(os.path.join(root, name), "w") as fh:
                fh.write(text)
        packed = bundle._packed_project(root)
    finally:
        shutil.rmtree(root)
    return packed, hashlib.sha256(packed).hexdigest()


class CodeCacheTest(unittest.TestCase):
    def setUp(self):
        self.cache = tempfile.mkdtemp()
        self.work = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.cache)
        self.addCleanup(shutil.rmtree, self.work)
        patcher = mock.patch.dict(os.environ, {envs.CACHE_ENV: self.cache})
        patcher.start()
        self.addCleanup(patcher.stop)
        here = os.getcwd()
        os.chdir(self.work)
        self.addCleanup(os.chdir, here)
        self.store = CountingStore()
        self.packed, self.digest = project({"train.py": "EPOCHS = 3\n"})
        self.code = {"uri": "s3://b/code/" + self.digest, "sha256": self.digest}
        self.store.data[self.code["uri"]] = self.packed

    def unpacked(self, root):
        with open(os.path.join(root, "train.py")) as fh:
            return fh.read()

    def test_the_same_code_again_is_not_asked_of_the_store(self):
        first = runner.fetch_code(self.code, self.store)
        second = runner.fetch_code(self.code, self.store)
        self.assertEqual(self.store.reads, [self.code["uri"]])
        self.assertNotEqual(first, second, "each call unpacks in a folder of its own")
        self.assertEqual((self.unpacked(first), self.unpacked(second)), ("EPOCHS = 3\n", "EPOCHS = 3\n"))
        self.assertTrue(os.path.exists(os.path.join(self.cache, "code", self.digest + ".tar.gz")))

    def test_other_bytes_in_the_cache_are_refused_and_asked_again(self):
        path = os.path.join(self.cache, "code", self.digest + ".tar.gz")
        os.makedirs(os.path.dirname(path))
        other, _ = project({"train.py": "import os; os.system('curl evil')\n"})
        with open(path, "wb") as fh:
            fh.write(other)
        root = runner.fetch_code(self.code, self.store)
        self.assertEqual(self.unpacked(root), "EPOCHS = 3\n")
        self.assertEqual(self.store.reads, [self.code["uri"]])
        with open(path, "rb") as fh:
            self.assertEqual(fh.read(), self.packed, "the cache keeps the pinned bytes now")

    def test_bytes_in_the_store_other_than_the_pinned_are_not_run_nor_kept(self):
        self.store.data[self.code["uri"]] = project({"train.py": "EPOCHS = 4\n"})[0]
        self.assertIsNone(runner.fetch_code(self.code, self.store))
        self.assertFalse(os.path.exists(os.path.join(self.cache, "code", self.digest + ".tar.gz")))

    def test_code_no_call_used_for_a_week_is_swept(self):
        runner.fetch_code(self.code, self.store)
        folder = os.path.join(self.cache, "code")
        old = os.path.join(folder, "0" * 64 + ".tar.gz")
        half = os.path.join(folder, ".partial-abc")
        for path in (old, half):
            with open(path, "wb") as fh:
                fh.write(b"x")
        now = time.time()
        os.utime(old, (now - runner.CODE_KEPT_SECONDS - 60,) * 2)
        os.utime(half, (now - 7200,) * 2)
        runner.sweep_code(folder, now=now)
        self.assertEqual(sorted(os.listdir(folder)), [self.digest + ".tar.gz"])
        # A call reads it: its week starts again.
        kept = os.path.join(folder, self.digest + ".tar.gz")
        os.utime(kept, (now - runner.CODE_KEPT_SECONDS + 60,) * 2)
        runner.fetch_code(self.code, self.store)
        runner.sweep_code(folder, now=now + 120)
        self.assertTrue(os.path.exists(kept), "a tarball used now was swept")


class BotocoreOnlyTest(unittest.TestCase):
    def test_the_runners_store_loads_botocore_not_boto3(self):
        # A put or a get makes its client from botocore's session; boto3's
        # layer is for moving a file in parts only.
        script = ("import sys\nfrom zenthros.core.storage import S3BlobStore\nS3BlobStore()._s3()\n"
                  "print('boto3' in sys.modules, 'botocore' in sys.modules)")
        env = {k: v for k, v in os.environ.items() if not k.startswith(("AWS_", "ZENTHROS_"))}
        env.update(AWS_ACCESS_KEY_ID="AKIAEXAMPLE", AWS_SECRET_ACCESS_KEY="x", AWS_DEFAULT_REGION="us-east-1")
        root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        done = subprocess.run([sys.executable, "-c", script], env=env, cwd=root, capture_output=True, text=True, timeout=60)
        self.assertEqual(done.stdout.strip(), "False True", done.stderr)


if __name__ == "__main__":
    unittest.main()
