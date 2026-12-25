#!/usr/bin/env python3

# SPDX-License-Identifier: Apache-2.0

"""The machine keeps what it brought by its SHA-256 (zenthros.remote.bydigest):
a call with the same code, file or argument takes it from there and does not
ask the store; and when the runner does read or write the bucket, it does so with botocore alone
(boto3's layer cost 15-25 ms, and its client was the runner's 160 ms)."""

import contextlib
import errno
import hashlib
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

from zenthros.core.storage import MemoryBlobStore, partial_path
from zenthros.remote import bundle, bydigest, envs, runner

from support import s3_extra


class CountingStore(MemoryBlobStore):
    def __init__(self):
        super().__init__()
        self.reads, self.slow = [], 0

    def get(self, uri):
        self.reads.append(uri)
        time.sleep(self.slow)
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
        bydigest._left = 0  # a job of its own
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

    def path(self, digest=None):
        return os.path.join(self.cache, "data", digest or self.digest)

    def kept(self):
        return sorted(name for name in os.listdir(os.path.join(self.cache, "data")) if not name.startswith(".turn-"))

    def test_the_same_code_again_is_not_asked_of_the_store(self):
        first = runner.fetch_code(self.code, self.store)
        second = runner.fetch_code(self.code, self.store)
        self.assertEqual(self.store.reads, [self.code["uri"]])
        self.assertNotEqual(first, second, "each call unpacks in a folder of its own")
        self.assertEqual((self.unpacked(first), self.unpacked(second)), ("EPOCHS = 3\n", "EPOCHS = 3\n"))
        self.assertEqual(self.kept(), [self.digest])

    def test_other_bytes_in_the_cache_are_refused_and_asked_again(self):
        os.makedirs(os.path.dirname(self.path()))
        other, _ = project({"train.py": "import os; os.system('curl evil')\n"})
        Path(self.path()).write_bytes(other)
        self.assertEqual(self.unpacked(runner.fetch_code(self.code, self.store)), "EPOCHS = 3\n")
        self.assertEqual(self.store.reads, [self.code["uri"]])
        self.assertEqual(Path(self.path()).read_bytes(), self.packed, "the cache keeps the pinned bytes now")

    def test_bytes_in_the_store_other_than_the_pinned_are_not_run_nor_kept(self):
        self.store.data[self.code["uri"]] = project({"train.py": "EPOCHS = 4\n"})[0]
        self.assertIsNone(runner.fetch_code(self.code, self.store))
        self.assertEqual(self.kept(), [])

    def test_what_no_job_used_for_a_week_is_swept(self):
        runner.fetch_code(self.code, self.store)
        old, half = self.path("0" * 64), partial_path(self.path("1" * 64))
        for path in (old, half):
            Path(path).write_bytes(b"x")
        now = time.time()
        os.utime(old, (now - bydigest.KEPT_SECONDS - 60,) * 2)
        os.utime(half, (now - 7200,) * 2)
        bydigest.sweep(now=now)
        self.assertEqual(self.kept(), [self.digest])
        # A call reads it: its week starts again.
        os.utime(self.path(), (now - bydigest.KEPT_SECONDS + 60,) * 2)
        runner.fetch_code(self.code, self.store)
        bydigest.sweep(now=now + 120)
        self.assertEqual(self.kept(), [self.digest], "one used now was swept")

    def files(self, *sizes):
        """An object of each size, in the store: (uri, digest) of each."""
        found = []
        for number, size in enumerate(sizes):
            raw = bytes([number]) * size
            uri = f"s3://b/data/{number}"
            self.store.data[uri] = raw
            found.append((uri, hashlib.sha256(raw).hexdigest()))
        return found

    def test_it_takes_its_share_of_the_disk_and_the_oldest_goes_first(self):
        files = self.files(400, 400, 400, 2000)
        with mock.patch.object(bydigest.shutil, "disk_usage", lambda _: mock.Mock(free=10_000 - sum(
                os.path.getsize(self.path(name)) for name in self.kept()))):
            for number, (uri, digest) in enumerate(files):
                bydigest.fetch(uri, digest, self.store, os.path.join(self.work, "file"))
                self.assertEqual(os.path.getsize(os.path.join(self.work, "file")), len(self.store.data[uri]))
                with contextlib.suppress(FileNotFoundError):  # the one that does not fit
                    os.utime(self.path(digest), (time.time() - 100 + number,) * 2)
        self.assertEqual(self.kept(), sorted(digest for _, digest in files[1:3]))

    def test_a_folder_of_many_files_looks_at_the_disk_once(self):
        with mock.patch.object(bydigest, "sweep", wraps=bydigest.sweep) as swept:
            for uri, digest in self.files(*[100] * 50):
                bydigest.fetch(uri, digest, self.store, os.path.join(self.work, "file"))
        self.assertEqual(swept.call_count, 1)

    def test_nor_does_a_full_one_look_again_for_each(self):
        with mock.patch.object(bydigest.shutil, "disk_usage", lambda _: mock.Mock(free=100_000 - sum(
                os.path.getsize(self.path(name)) for name in self.kept()))), \
                mock.patch.object(bydigest, "sweep", wraps=bydigest.sweep) as swept:
            for uri, digest in self.files(*[100] * 200):  # twice its share
                bydigest.fetch(uri, digest, self.store, os.path.join(self.work, "file"))
        self.assertLessEqual(swept.call_count, 15)
        self.assertGreaterEqual(len(self.kept()), 85, "and it is left nearly full")

    def test_what_another_job_ends_meanwhile_fails_no_call(self):
        [(uri, digest)] = self.files(1000)
        gone = partial_path(self.path("2" * 64))
        os.makedirs(os.path.dirname(gone))
        listed = os.scandir

        def while_it_looks(where):
            Path(gone).write_bytes(b"x")
            entries = list(listed(where))
            os.remove(gone)
            return contextlib.nullcontext(entries)

        with mock.patch.object(bydigest.os, "scandir", while_it_looks):
            bydigest.fetch(uri, digest, self.store, os.path.join(self.work, "file"))
        self.assertEqual(self.kept(), [digest])

    def test_a_disk_that_takes_no_more_leaves_the_call_as_it_was(self):
        [(uri, digest)] = self.files(1000)
        full = OSError(errno.ENOSPC, "No space left on device")
        for what in ("makedirs", "scandir", "replace"):
            with self.subTest(what), mock.patch.object(bydigest, "os", mock.Mock(wraps=os, path=os.path)) as broken:
                getattr(broken, what).side_effect = full
                bydigest._left = 0
                self.assertEqual(bydigest.read(uri, digest, lambda: self.store.get(uri)), self.store.data[uri])
                bydigest.fetch(uri, digest, self.store, os.path.join(self.work, "file"))
                self.assertEqual(Path(self.work, "file").read_bytes(), self.store.data[uri])

    def test_a_function_that_writes_in_its_file_changes_no_other_calls(self):
        [(uri, digest)] = self.files(1000)
        path = os.path.join(self.work, "file")
        for _ in range(2):
            bydigest.fetch(uri, digest, self.store, path)
            self.assertEqual(Path(path).read_bytes(), self.store.data[uri])
            Path(path).write_bytes(b"mine")
        self.assertEqual(self.store.reads, [uri])

    def test_jobs_at_once_bring_the_same_bytes_once(self):
        [(uri, digest)] = self.files(1000)
        self.store.slow = 0.2
        jobs = [threading.Thread(target=bydigest.read, args=(uri, digest, lambda: self.store.get(uri))) for _ in range(4)]
        for job in jobs:
            job.start()
        for job in jobs:
            job.join()
        self.assertEqual(self.store.reads, [uri])

    def test_a_place_that_goes_with_its_job_keeps_nothing(self):
        [(uri, digest)] = self.files(1000)
        with mock.patch.dict(os.environ, {"HOME": self.work}):
            del os.environ[envs.CACHE_ENV]
            bydigest.fetch(uri, digest, self.store, os.path.join(self.work, "file"))
            self.assertEqual([name for _, _, names in os.walk(self.work) for name in names], ["file"])
            os.environ[envs.OWNER_ENV] = "/agent/job"  # a container's agent, job after job
            bydigest.fetch(uri, digest, self.store, os.path.join(self.work, "file"))
            self.assertIn(digest, [name for _, _, names in os.walk(self.work) for name in names])


@s3_extra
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
