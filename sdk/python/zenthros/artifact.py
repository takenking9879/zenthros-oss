# SPDX-License-Identifier: Apache-2.0

"""One reference to stored bytes: where they are and their SHA-256. A result, a
step's output and a cache entry all say it this way, the same form a job
reports its result in (operator/pkg/resultdigest). The bytes live in a store or
a path; only this travels.

A folder is published as its files and, last, a list of each one's digest: with
no list, the folder is not published."""

import hashlib
import json
import os
from dataclasses import dataclass

from zenthros.core.storage import AT_ONCE, local_path

# The last object of a published folder.
FOLDER_LIST = ".zenthros-artifact-list.json"
_CHUNK = 1 << 20


def sha256_of(path):
    """The SHA-256 of a file, read as a stream."""
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        while chunk := handle.read(_CHUNK):
            digest.update(chunk)
    return digest.hexdigest()


@dataclass(frozen=True)
class Artifact:
    """Stored bytes by reference. sha256 is what they must hash to; version,
    what the store said it was when last seen (StoredObject.version), for what
    is too large to read each time."""

    uri: str
    sha256: str = ""
    size: int = None
    version: str = ""

    def to_dict(self):
        out = {"uri": self.uri, "sha256": self.sha256}
        if self.size is not None:
            out["size"] = self.size
        if self.version:
            out["version"] = self.version
        return out

    @classmethod
    def from_dict(cls, raw):
        return cls(raw["uri"], raw.get("sha256", ""), raw.get("size"), raw.get("version", ""))

    def __str__(self):
        return self.uri

    def __fspath__(self):
        """A file:// or plain path's own path, to hand to open(); a bucket's
        URI has none."""
        path = local_path(self.uri)
        if path is None:
            raise TypeError(f"{self.uri} is not on this file system; read it with zenthros.files")
        return path


def of_file(path, uri=None):
    """The Artifact of a local file, by its content."""
    return Artifact(uri or os.path.abspath(path), sha256_of(path), os.path.getsize(path))


@dataclass(frozen=True)
class Sent(Artifact):
    """What upload= put in the store for a call. Where it runs, the function gets
    a file or a folder of this name, each byte checked against its digest."""

    name: str = "data"
    folder: bool = False

    def fetch(self, store, into):
        """The path in the folder into it was put at, or ValidationError when
        bytes differ. The machine keeps them for the next call (bydigest)."""
        from concurrent.futures import ThreadPoolExecutor

        from zenthros.remote import bydigest

        path = os.path.join(into, self.name)
        if not self.folder:
            bydigest.fetch(self.uri, self.sha256, store, path)
            return path
        listing = bydigest.read(self.uri, self.sha256, lambda: store.get(self.uri))
        files = [(entry, os.path.join(path, *entry["path"].split("/"))) for entry in json.loads(listing)["files"]]
        for folder in {os.path.dirname(target) for _, target in files}:
            os.makedirs(folder, exist_ok=True)
        with ThreadPoolExecutor(AT_ONCE) as pool:
            list(pool.map(lambda one: bydigest.fetch(one[0]["uri"], one[0]["sha256"], store, one[1]), files))
        return path


@dataclass(frozen=True)
class Kept(Artifact):
    """An argument the call stored apart, by its digest (upload.keep_arguments).
    Where it runs, the function gets its value, opened only once its bytes
    are the ones the call named: the call itself is pinned by its spec.
    content: the SHA-256 of the value alone, for one that is the result of
    another call, stored with how it ran."""

    content: str = ""

    def value(self, store):
        from zenthros.remote import bundle, bydigest, payload

        raw = bydigest.read(self.uri, self.sha256, lambda: store.get(self.uri))
        return bundle.cloudpickle().loads(payload.load(raw)["value"])


@dataclass(frozen=True)
class Items(Artifact):
    """A map's items, stored apart as one object: each task brings its own, not
    all of them. places: where each one's bytes start, how many they are and
    their SHA-256."""

    places: tuple = ()

    def item(self, index, store):
        from zenthros.remote import bundle, bydigest

        start, size, sha256 = self.places[index]
        return bundle.cloudpickle().loads(bydigest.read(self.uri, sha256, lambda: store.part(self.uri, start, size)))

    def all(self, store):
        from zenthros.remote import bundle, bydigest

        raw = bydigest.read(self.uri, self.sha256, lambda: store.get(self.uri))
        return [bundle.cloudpickle().loads(raw[start:start + size]) for start, size, _ in self.places]
