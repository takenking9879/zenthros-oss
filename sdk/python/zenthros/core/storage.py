# SPDX-License-Identifier: Apache-2.0

"""Blob stores: put and get by URI, and ls of a prefix (zenthros.files).

store_for(uri) picks one by its kind (kind_of): s3:// (botocore), gs://
(google-cloud-storage), else the local filesystem.
ZENTHROS_CHECKPOINT_LOCAL_ROOT maps every scheme onto a local directory
(tests, Floci without S3). Which kind of store a URI names, whether it is
under a root, and the path a file:// URI names are asked here, nowhere
else.
"""

import contextlib
import datetime
import glob
import hashlib
import json
import os
import shutil
import sys
import uuid
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlparse

from zenthros import errors
from zenthros.core.env import JobEnv


@dataclass(frozen=True)
class StoredObject:
    """One object of a listing: its URI, its size in bytes, when it was
    last written (UTC), and what changes whenever it is written again (a
    generation, an ETag), which its size and date do not promise."""

    uri: str
    size: int
    modified: datetime.datetime = None
    version: str = ""


# The kinds of store a URI names (kind_of).
S3 = "s3"
GCS = "gs"
FILE = "file"
CARRIED = "carried"
PATH = "path"
BUCKETS = (S3, GCS)
_FILE_PREFIX = "file://"


def kind_of(uri):
    """Which kind of store uri names: S3 or GCS (a bucket), FILE (a file://
    URI), CARRIED (the job's own files, CARRIED_ROOT), PATH (a path of this
    file system), or its scheme for anything else ("http", "https")."""
    text = str(uri or "")
    if is_carried(text):
        return CARRIED
    scheme, sep, _ = text.partition("://")
    return scheme if sep else PATH


def is_bucket(uri):
    """Whether uri names an object or a prefix of a bucket (s3://, gs://)."""
    return kind_of(uri) in BUCKETS


def local_path(uri):
    """The path of this file system a file:// URI or a path names; None for
    any other kind."""
    text = str(uri or "")
    kind = kind_of(text)
    if kind == FILE:
        return text[len(_FILE_PREFIX):]
    return text if kind == PATH else None


def under(uri, root):
    """Whether uri is root itself or in it: root, then "/". A folder whose
    name only starts like root's (s3://b/cache-old beside s3://b/cache) is
    not in it. Nothing is under no root."""
    root = str(root or "").rstrip("/")
    text = str(uri or "")
    return bool(root) and (text.rstrip("/") == root or text.startswith(root + "/"))


# How many objects move at once: each is a round trip, and most are small.
AT_ONCE = 16


class BlobStore:
    """A store by URI. Every store puts and gets bytes; put_file and get_file
    move a local file, here through memory, streamed where the store can.
    An object that is not there is FileNotFoundError from every read."""

    def put(self, uri, payload):
        raise NotImplementedError

    def get(self, uri):
        raise NotImplementedError

    def get_all(self, uris):
        """The bytes of each of uris that is there, by its URI."""
        from concurrent.futures import ThreadPoolExecutor

        def read(uri):
            with contextlib.suppress(FileNotFoundError):
                return self.get(uri)

        uris = list(uris)
        if len(uris) < 2:
            found = map(read, uris)
        else:
            with ThreadPoolExecutor(min(AT_ONCE, len(uris))) as pool:
                found = list(pool.map(read, uris))
        return {uri: raw for uri, raw in zip(uris, found) if raw is not None}

    def where(self, uri):
        """What names uri's object in this process, whichever store object
        reaches it: the URI itself for a bucket or a path."""
        return uri

    def lasts(self, uri):  # noqa: ARG002 - of a store that keeps some
        """Whether uri's object is there for the next call too."""
        return True

    def put_file(self, uri, path):
        return self.put(uri, Path(path).read_bytes())

    def tail(self, uri, size):
        """The object's last size bytes (all of it, when shorter)."""
        return self.get(uri)[-size:]

    def part(self, uri, start, size):
        """The object's size bytes from start on."""
        return self.get(uri)[start:start + size]

    def get_file(self, uri, path):
        """The object into a local file, which appears only once complete."""
        partial = partial_path(path)
        try:
            Path(partial).write_bytes(self.get(uri))
            os.replace(partial, path)
        finally:
            if os.path.exists(partial):
                os.remove(partial)
        return path


class MemoryBlobStore(BlobStore):
    def __init__(self):
        self.data = {}
        # When each object was put (StoredObject.modified); one set in data
        # by hand was written now.
        self.written = {}

    def put(self, uri, payload):
        self.data[uri] = payload
        self.written[uri] = datetime.datetime.now(datetime.timezone.utc)
        return uri

    def get(self, uri):
        if uri not in self.data:
            raise FileNotFoundError(uri)
        return self.data[uri]

    def ls(self, prefix):
        now = datetime.datetime.now(datetime.timezone.utc)
        return [StoredObject(uri, len(payload), self.written.get(uri, now), hashlib.sha256(payload).hexdigest())
                for uri, payload in sorted(self.data.items()) if uri.startswith(str(prefix))]

    def delete(self, uri):
        self.data.pop(uri, None)

    def where(self, uri):
        return (self, uri)


class FileBlobStore(BlobStore):
    """file://, local paths, and s3:// or gs:// under an injected local root."""

    def __init__(self, root=None):
        self.root = Path(root) if root else None

    def put(self, uri, payload):
        """All of payload or none of it: whoever reads the path never sees a
        part, as with a bucket's PUT."""
        path = self._path(uri)
        path.parent.mkdir(parents=True, exist_ok=True)
        partial = Path(partial_path(path))
        try:
            partial.write_bytes(payload)
            os.replace(partial, path)
        finally:
            partial.unlink(missing_ok=True)
        return uri

    def get(self, uri):
        return self._path(uri).read_bytes()

    def put_file(self, uri, path):
        """A local file in, copied in pieces, never whole in memory: all of
        it or none, as put."""
        target = self._path(uri)
        target.parent.mkdir(parents=True, exist_ok=True)
        _copy_whole(path, partial_path(target), target)
        return uri

    def get_file(self, uri, path):
        """The object into a local file, copied in pieces; the file appears
        only once complete."""
        _copy_whole(self._path(uri), partial_path(path), path)
        return path

    def tail(self, uri, size):
        with open(self._path(uri), "rb") as handle:
            handle.seek(0, os.SEEK_END)
            handle.seek(max(0, handle.tell() - size))
            return handle.read()

    def part(self, uri, start, size):
        with open(self._path(uri), "rb") as handle:
            handle.seek(start)
            return handle.read(size)

    def delete(self, uri):
        self._path(uri).unlink(missing_ok=True)

    def where(self, uri):
        return str(self._path(uri))

    def ls(self, prefix):
        """The files whose path starts with prefix's, as URIs of prefix's
        kind: a folder lists its whole tree."""
        prefix = str(prefix)
        base = self._path(prefix)
        start = str(base) + (os.sep if base.is_dir() else "")
        # Only what starts with prefix: a store's folder can hold many jobs.
        tops = [base] if base.is_dir() else base.parent.glob(glob.escape(base.name) + "*")
        files = (found for top in tops for found in ([top] if top.is_file() else top.rglob("*")))
        found = []
        for path in sorted(p for p in files if p.is_file() and str(p).startswith(start)):
            stat = path.stat()
            rel = os.path.relpath(path, base).replace(os.sep, "/")
            if is_bucket(prefix):
                uri = prefix.rstrip("/") + "/" + rel if base.is_dir() else prefix + str(path)[len(str(base)):]
            else:
                uri = str(path)
            found.append(StoredObject(uri, stat.st_size,
                                      datetime.datetime.fromtimestamp(stat.st_mtime, datetime.timezone.utc),
                                      f"{stat.st_mtime_ns}-{stat.st_ctime_ns}-{stat.st_ino}"))
        return found

    def _path(self, uri):
        path = local_path(uri)
        if path is not None:
            return Path(path)
        if self.root is None:
            raise errors.CheckpointError(
                "CHECKPOINT_REJECTED", "an object-store URI needs an object store or a local root")
        parsed = urlparse(uri)
        return self.root / parsed.netloc / parsed.path.lstrip("/")


def partial_path(path):
    """Where a file for path is written until it is whole: its own for each
    write, so two at once into one path (the ranks of a job on one machine
    restoring the checkpoint they share) never move or delete each other's.
    Hidden beside path, as an editor's."""
    path = os.fspath(path)
    folder, name = os.path.split(path)
    return os.path.join(folder, f".{name}.{uuid.uuid4().hex[:8]}.part")


def is_partial(name):
    """Whether a file's name is one partial_path gives."""
    return name.startswith(".") and name.endswith(".part")


def _copy_whole(source, partial, target):
    """source into target by way of partial, in pieces: target appears only
    once complete."""
    try:
        shutil.copyfile(source, partial)
        os.replace(partial, target)
    finally:
        if os.path.exists(partial):
            os.remove(partial)


# What a machine with no role of its own reads a gs:// store with: the key of an
# account that reaches only that prefix (userstore.job_key), sealed to it.
GCS_KEY_ENV = "GOOGLE_STORE_KEY"


class GCSBlobStore(BlobStore):
    """gs:// put/get (pip install 'zenthros[gcs]')."""

    def __init__(self, client=None):
        self._client = client

    def _gcs(self):
        if self._client is None:
            from google.cloud import storage

            key = os.environ.get(GCS_KEY_ENV)
            self._client = storage.Client.from_service_account_info(json.loads(key)) if key else storage.Client()
        return self._client

    @staticmethod
    def _missing(exc):
        """Whether google-cloud-storage's exc says the object is not there."""
        return exc.__class__.__name__ == "NotFound" or getattr(exc, "code", None) == 404

    def put(self, uri, payload):
        bucket, key = parse_gs_uri(uri)
        self._gcs().bucket(bucket).blob(key).upload_from_string(payload)
        return uri

    def _download(self, uri, **span):
        bucket, key = parse_gs_uri(uri)
        try:
            data = self._gcs().bucket(bucket).blob(key).download_as_bytes(**span)
        except Exception as exc:
            if self._missing(exc):
                raise FileNotFoundError(uri) from exc
            raise
        if data is None:
            raise FileNotFoundError(uri)
        return data

    def get(self, uri):
        return self._download(uri)

    def tail(self, uri, size):
        return self._download(uri, start=-size)

    def part(self, uri, start, size):
        return self._download(uri, start=start, end=start + size - 1)

    def put_file(self, uri, path):
        bucket, key = parse_gs_uri(uri)
        self._gcs().bucket(bucket).blob(key).upload_from_filename(os.fspath(path))
        return uri

    def get_file(self, uri, path):
        bucket, key = parse_gs_uri(uri)
        partial = partial_path(path)
        try:
            self._gcs().bucket(bucket).blob(key).download_to_filename(partial)
            os.replace(partial, path)
        except Exception as exc:
            if self._missing(exc):
                raise FileNotFoundError(uri) from exc
            raise
        finally:
            if os.path.exists(partial):
                os.remove(partial)
        return path

    def delete(self, uri):
        """Delete one object; one already gone is no error."""
        bucket, key = parse_gs_uri(uri)
        try:
            self._gcs().bucket(bucket).blob(key).delete()
        except Exception as exc:
            if not self._missing(exc):
                raise

    def ls(self, prefix):
        parsed = urlparse(str(prefix))
        return [StoredObject(f"gs://{parsed.netloc}/{blob.name}", blob.size or 0, blob.updated, str(blob.generation or ""))
                for blob in self._gcs().list_blobs(parsed.netloc, prefix=parsed.path.lstrip("/"))]


def renewed_session():
    """A botocore session whose credentials the job's agent renews (the
    hub's store: ZENTHROS_STORE_EXPIRES says when the ones it started with
    end), or None, botocore's own chain. botocore asks for newer ones before
    those it holds end, so a job outlives its first credentials; tools that
    read AWS_ACCESS_KEY_ID themselves get only the first ones."""
    env = JobEnv.current()
    if not env.store_expires or not env.endpoint or not os.environ.get("AWS_ACCESS_KEY_ID"):
        return None
    from botocore.credentials import RefreshableCredentials
    from botocore.session import get_session

    from zenthros.core.agent import AgentClient

    agent = AgentClient(env)

    def renewed():
        answer = agent.store_credentials(env.job_id)
        return {"access_key": answer["accessKeyId"], "secret_key": answer["secretAccessKey"],
                "token": answer["sessionToken"], "expiry_time": answer["expires"]}

    first = {"access_key": os.environ["AWS_ACCESS_KEY_ID"], "secret_key": os.environ.get("AWS_SECRET_ACCESS_KEY", ""),
             "token": os.environ.get("AWS_SESSION_TOKEN", ""),
             "expiry_time": datetime.datetime.fromtimestamp(env.store_expires, datetime.timezone.utc).isoformat()}
    session = get_session()
    session._credentials = RefreshableCredentials.create_from_metadata(first, renewed, "zenthros-store")
    return session


class S3BlobStore(BlobStore):
    """s3:// put/get with botocore (pip install 'zenthros[s3]'): boto3's own
    layer is loaded only to move a file in parts (put_file, get_file).
    Credentials come from botocore's chain (an instance role, env, or a
    profile), or in a job that holds the hub's store credentials from its
    agent, renewed."""

    def __init__(self, client=None):
        self._client = client

    def _s3(self):
        if self._client is None:
            try:
                from botocore.session import get_session
            except ImportError as exc:
                raise errors.CheckpointError(
                    "CHECKPOINT_REJECTED", "s3:// needs boto3: pip install 'zenthros[s3]'") from exc
            self._client = (renewed_session() or get_session()).create_client("s3")
        return self._client

    def _transfer(self):
        """boto3's transfer manager on this client: multipart, in threads."""
        from boto3.s3.transfer import S3Transfer

        return S3Transfer(self._s3())

    @staticmethod
    def _missing(exc):
        """Whether botocore's exc says the object is not there."""
        return getattr(exc, "response", {}).get("Error", {}).get("Code", "") in ("NoSuchKey", "404", "NotFound")

    def put(self, uri, payload):
        bucket, key = parse_s3_uri(uri)
        self._s3().put_object(Bucket=bucket, Key=key, Body=payload)
        return uri

    def _object(self, uri, **span):
        bucket, key = parse_s3_uri(uri)
        try:
            return self._s3().get_object(Bucket=bucket, Key=key, **span)["Body"].read()
        except Exception as exc:
            if self._missing(exc):
                raise FileNotFoundError(uri) from exc
            raise

    def get(self, uri):
        return self._object(uri)

    def tail(self, uri, size):
        return self._object(uri, Range=f"bytes=-{size}")

    def part(self, uri, start, size):
        return self._object(uri, Range=f"bytes={start}-{start + size - 1}")

    def put_file(self, uri, path):
        """Upload a local file, read as it is sent (multipart when large)."""
        bucket, key = parse_s3_uri(uri)
        self._transfer().upload_file(os.fspath(path), bucket, key)
        return uri

    def get_file(self, uri, path):
        """Download an object into a local file, which appears only once
        complete."""
        bucket, key = parse_s3_uri(uri)
        partial = partial_path(path)
        try:
            self._transfer().download_file(bucket, key, partial)
            os.replace(partial, path)
        except Exception as exc:
            if self._missing(exc):
                raise FileNotFoundError(uri) from exc
            raise
        finally:
            if os.path.exists(partial):
                os.remove(partial)
        return path

    def delete(self, uri):
        """Delete one object; one already gone is no error."""
        bucket, key = parse_s3_uri(uri)
        self._s3().delete_object(Bucket=bucket, Key=key)

    def ls(self, prefix):
        """Every object under prefix, page by page."""
        parsed = urlparse(str(prefix))
        if parsed.scheme != "s3" or not parsed.netloc:
            raise errors.ValidationError(f"invalid s3 prefix: {prefix}")
        pages = self._s3().get_paginator("list_objects_v2").paginate(Bucket=parsed.netloc, Prefix=parsed.path.lstrip("/"))
        return [StoredObject(f"s3://{parsed.netloc}/{item['Key']}", item.get("Size", 0), item.get("LastModified"), item.get("ETag", ""))
                for page in pages for item in page.get("Contents") or []]


# A job with no bucket carries what it needs in its own files (remote/carried.py):
# URIs of this root, unpacked in this folder of the job's directory.
CARRIED_ROOT = "inline://job"
CARRIED_FOLDER = ".zenthros-carried"


def is_carried(uri):
    return str(uri).startswith(CARRIED_ROOT + "/")


def carried_on_this_machine():
    return os.path.join(os.getcwd(), CARRIED_FOLDER)


class CarriedHere(FileBlobStore):
    """What a job with no bucket carries, on its machine: in its directory, or
    its project where the machine keeps it, on the job's PYTHONPATH."""

    def _path(self, uri):
        path = super()._path(uri)
        if path.exists():
            return path
        kept = (Path(folder) / CARRIED_FOLDER / path.relative_to(self.root) for folder in sys.path)
        return next((there for there in kept if there.exists()), path)


def store_for(uri="", env=None):
    """The store for uri. With a local root set, every URI maps onto it."""
    uri = str(uri or "")
    if is_carried(uri):
        # In the job's own files, wherever its store is.
        return CarriedHere(root=carried_on_this_machine())
    env = env or JobEnv.current()
    if env.local_root:
        return FileBlobStore(root=env.local_root)
    kind = kind_of(uri)
    if kind == S3:
        return S3BlobStore()
    if kind == GCS:
        return GCSBlobStore()
    return FileBlobStore()


# The marks this process left (mark_call_folder).
_MARKED = set()


def mark_call_folder(store, env=None):
    """Leave the mark of a call that went through the hub (JobEnv.call_mark)
    in its folder before the first thing written there, once per process:
    without it ws.clean took the folder for no call's, and what the call
    wrote there stayed in the store for good. Nothing for any other job."""
    mark = (env or JobEnv.current()).call_mark
    if mark and mark not in _MARKED:
        store.put(mark, b"")
        _MARKED.add(mark)


def object_counts(uris):
    """{uri: how many objects its store lists under it}. Reads no data. A
    place runs it to say what it sees (a pipeline's plan with probe=True):
    it is here, in what every call ships, so that it is there by name."""
    return {uri: len(store_for(uri).ls(uri)) for uri in uris}


def parse_s3_uri(uri):
    parsed = urlparse(str(uri or ""))
    if parsed.scheme != "s3" or not parsed.netloc or not parsed.path.lstrip("/"):
        raise errors.CheckpointError("CHECKPOINT_REJECTED", f"invalid s3 uri: {uri}")
    return parsed.netloc, parsed.path.lstrip("/")


def parse_gs_uri(uri):
    parsed = urlparse(str(uri or ""))
    if parsed.scheme != "gs" or not parsed.netloc or not parsed.path:
        raise errors.CheckpointError("CHECKPOINT_REJECTED", f"invalid gs uri: {uri}")
    return parsed.netloc, parsed.path.lstrip("/")
