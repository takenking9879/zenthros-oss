# SPDX-License-Identifier: Apache-2.0

"""The secrets this computer keeps: the key configure(token=) is given never
shows in a repr of the settings; a key file is written by
config.write_private alone (0600, all of it or nothing, the first of two
makers kept); and one that holds less than a key is refused, never used as
one (an entry signed with an empty key is anyone's to forge, and an empty
job key is no key for a machine)."""

import base64
import os
import shutil
import stat
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from zenthros import cache, config, errors, userstore
from zenthros.remote import options


def _private(test, path):
    if os.name != "nt":
        test.assertEqual(stat.S_IMODE(os.stat(path).st_mode), 0o600)


class Folder(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.folder, True)
        # Never the person's zenconfig: settings() reads it.
        path = os.path.join(self.folder, "config")
        with open(path, "w") as fh:
            fh.write("{}")
        patched = mock.patch.dict(os.environ, {"ZENTHROS_CONFIG": path})
        patched.start()
        self.addCleanup(patched.stop)


class SecretReprTest(Folder):
    def test_the_settings_repr_holds_no_token(self):
        with options.configure(token="a-token-value", server="https://hub.example", workspace="w") as current:
            self.assertNotIn("a-token-value", repr(current))


class WritePrivateTest(Folder):
    def test_a_file_is_its_owners_and_whole(self):
        path = os.path.join(self.folder, "keys", "k")
        config.write_private(path, b"one")
        config.write_private(path, "two")
        self.assertEqual(Path(path).read_bytes(), b"two")
        _private(self, path)
        self.assertEqual(os.listdir(os.path.dirname(path)), ["k"], "a scratch file stayed")

    def test_the_first_maker_is_kept(self):
        path = os.path.join(self.folder, "k")
        config.write_private(path, b"first", replace=False)
        with self.assertRaises(FileExistsError):
            config.write_private(path, b"second", replace=False)
        self.assertEqual(Path(path).read_bytes(), b"first")
        self.assertEqual(sorted(os.listdir(self.folder)), ["config", "k"])

    def test_the_first_maker_is_kept_where_files_take_no_hard_link(self):
        # A folder on a mount with no hard links (a synced drive, exFAT): the
        # key is still made there, once.
        path = os.path.join(self.folder, "k")
        with mock.patch.object(os, "link", side_effect=PermissionError(1, "Operation not permitted")):
            config.write_private(path, b"first", replace=False)
            with self.assertRaises(FileExistsError):
                config.write_private(path, b"second", replace=False)
        self.assertEqual(Path(path).read_bytes(), b"first")
        _private(self, path)
        self.assertEqual(sorted(os.listdir(self.folder)), ["config", "k"], "a scratch file stayed")


class SigningKeyTest(Folder):
    def setUp(self):
        super().setUp()
        self.path = os.path.join(self.folder, "cache", "cache.key")
        patched = mock.patch.object(cache, "key_path", return_value=self.path)
        patched.start()
        self.addCleanup(patched.stop)

    def test_a_key_is_made_once_and_kept_private(self):
        key = cache.signing_key()
        self.assertEqual(len(key), cache.KEY_BYTES)
        self.assertEqual(cache.signing_key(), key)
        _private(self, self.path)

    def test_of_two_makers_at_once_both_sign_with_the_first_ones(self):
        made, write = [], config.write_private

        def first_there(path, data, replace=True):
            # Another process made it between this one's read and write.
            write(path, b"k" * cache.KEY_BYTES, replace=False)
            made.append(data)
            write(path, data, replace=replace)

        with mock.patch.object(config, "write_private", side_effect=first_there):
            self.assertEqual(cache.signing_key(), b"k" * cache.KEY_BYTES)
        self.assertEqual(len(made), 1)

    def test_a_key_file_short_or_empty_is_not_a_key(self):
        for held in (b"", b"x" * 10):
            Path(self.path).parent.mkdir(exist_ok=True)
            Path(self.path).write_bytes(held)
            with self.subTest(bytes=len(held)), self.assertRaisesRegex(errors.ValidationError, "not a cache key"):
                cache.signing_key()

    def test_an_imported_key_is_whole_and_private(self):
        key = os.urandom(cache.KEY_BYTES)
        for wrong in ("", "not base64!", base64.b64encode(key[:10]).decode()):
            with self.subTest(text=wrong), self.assertRaises(errors.ValidationError):
                cache.import_key(wrong)
        cache.import_key(base64.b64encode(key).decode())
        self.assertEqual(cache.signing_key(), key)
        _private(self, self.path)


class JobKeyTest(Folder):
    def test_an_empty_job_key_file_is_not_a_key(self):
        path = Path(self.folder, "gcs-job-keys", "k.json")
        path.parent.mkdir()
        path.write_text("")
        with mock.patch.object(userstore, "_job_account", return_value=("zenthros-job-x", path)), \
                mock.patch.object(userstore, "_gcs", side_effect=AssertionError("made a new key")), \
                self.assertRaisesRegex(errors.ValidationError, "forget_job_key"):
            userstore.job_key("gs://my-bucket/zenthros")


if __name__ == "__main__":
    unittest.main()
