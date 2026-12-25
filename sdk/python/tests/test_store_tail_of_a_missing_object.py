# SPDX-License-Identifier: Apache-2.0

"""A missing object is FileNotFoundError from every read of a store, tail()
as get() and get_file(): each store says "not found" in one place, and a
contract on an s3:// or gs:// file that is not there says "<uri> is not
there", never the cloud library's own error."""

import unittest
from unittest import mock

try:
    from botocore.session import get_session
    from botocore.stub import Stubber
    from google.api_core import exceptions as gexc
except ImportError as missing:
    raise unittest.SkipTest("pip install 'zenthros[s3,gcs]'") from missing

from zenthros import contracts
from zenthros.core.storage import GCSBlobStore, S3BlobStore


def _s3_missing():
    client = get_session().create_client("s3", region_name="us-east-1", aws_access_key_id="x",
                                         aws_secret_access_key="y")
    stub = Stubber(client)
    for _ in range(3):
        stub.add_client_error("get_object", service_error_code="NoSuchKey", http_status_code=404)
    stub.activate()
    return S3BlobStore(client=client)


def _gcs_missing():
    client = mock.Mock()
    blob = client.bucket.return_value.blob.return_value
    blob.download_as_bytes.side_effect = gexc.NotFound("no such object")
    return GCSBlobStore(client=client)


class MissingObjectTest(unittest.TestCase):
    def test_s3_tail_of_a_missing_object_is_file_not_found(self):
        store = _s3_missing()
        with self.assertRaises(FileNotFoundError):
            store.get("s3://b/missing.bin")
        with self.assertRaises(FileNotFoundError):
            store.tail("s3://b/missing.bin", 8)

    def test_gcs_tail_of_a_missing_object_is_file_not_found(self):
        store = _gcs_missing()
        with self.assertRaises(FileNotFoundError):
            store.get("gs://b/missing.bin")
        with self.assertRaises(FileNotFoundError):
            store.tail("gs://b/missing.bin", 8)

    def test_a_contract_on_a_missing_bucket_file_says_it_is_not_there(self):
        for fmt in ("file", "parquet"):
            with self.subTest(format=fmt):
                with self.assertRaises(contracts.ContractError) as caught:
                    contracts.check_ref("s3://b/missing.parquet", {"format": fmt}, store=_s3_missing())
                self.assertIn("is not there", str(caught.exception))


if __name__ == "__main__":
    unittest.main()
