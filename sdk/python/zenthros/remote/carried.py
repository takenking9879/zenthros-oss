# SPDX-License-Identifier: Apache-2.0

"""A call with no bucket, and a small one with the hub's. What a machine needs
of it rides in the job's own files, up to what a job carries; its result comes
back in the job's final report, with its SHA-256, up to what a report carries.
Beyond those, with no bucket, it says what to do. The control plane carries no
data past that: a small call is all this is for.

The URIs have the shape of any store's, so nothing else tells them apart: the
machine reads them from its unpacked files, and this computer from the reports.

With the hub's bucket a call of SMALL_BYTES or less rides in its job too, and
a result of SMALL_BYTES or less comes back in the report, kept as long as the
job is: neither is written in the store, nor read from it, so a small call
loads no S3 client on the machine. A job that takes such a result as an
argument asks the hub for it (AgentClient.upstream_result)."""

import base64
import gzip
import io
import tarfile

from zenthros import errors
from zenthros.core.report import MAX_PAYLOAD_BYTES
from zenthros.core.storage import CARRIED_FOLDER as FOLDER
from zenthros.core.storage import CARRIED_ROOT as ROOT
from zenthros.core.storage import BlobStore, carried_on_this_machine, is_carried

# What a result may weigh: base64 of it and the report's own fields fit one report.
MAX_RESULT_BYTES = (MAX_PAYLOAD_BYTES - (4 << 10)) // 4 * 3
BYTES_KEY = "bytes"

NEEDS_A_BUCKET = "zenthros store gs://your-bucket/zenthros (or s3://)"

# With the hub's bucket: a call, and a result, this small go through the hub.
SMALL_BYTES = 16 << 10


carries = is_carried
root = carried_on_this_machine


def too_large(size):
    """What a result over the limit ends its call with."""
    return (f"the result packs to {size >> 10} KiB, and with no bucket a call brings back {MAX_RESULT_BYTES >> 10} KiB at most. "
            f"Give it a bucket ({NEEDS_A_BUCKET}), return less, or write it where it runs "
            "and return its path")


class CarriedStore(BlobStore):
    """This computer's side: what goes with the job, held until it is packed; and
    what came back, read from the job's reports. The caller verifies it against
    the digests the job reported, as with any store."""

    def __init__(self, client):
        self.client = client
        self.files = {}
        # The reports last read of each job: a map's N results are in the
        # reports of its tasks, read once, not once per result.
        self._reports = {}

    def put(self, uri, payload):
        self.files[uri] = payload
        return uri

    def saw(self, name, views):
        """The reports of job name, as its call read them once it ended:
        what get() looks in first."""
        self._reports[name] = views

    def get(self, uri):
        if uri in self.files:
            return self.files[uri]
        name = uri[len(ROOT) + 1:].partition("/")[0]
        found = _reported(self._reports.get(name, ()), uri)
        if found is None:
            # Not in what was read: the reports of now may hold it.
            self._reports[name] = self.client.latest_reports(name)
            found = _reported(self._reports[name], uri)
        return found if found is not None else self.in_job(name, uri)

    def in_job(self, name, uri):
        """What went in job name: its call and its project, in the job's own
        files. A project's URI names no job (its digest does): ask its job."""
        inline = self.client.source_of(name)
        if not inline:
            raise FileNotFoundError(uri)
        with tarfile.open(fileobj=io.BytesIO(base64.b64decode(inline))) as tar:
            try:
                return tar.extractfile(f"{FOLDER}/job/{uri[len(ROOT) + 1:]}").read()
            except KeyError:
                raise FileNotFoundError(uri) from None

    def ls(self, prefix):
        return []

    def delete(self, uri):
        self.files.pop(uri, None)

    def where(self, uri):
        """What one job carries is that job's alone: the same URI in another
        call's store is another place."""
        return (self, uri)


class ReportedStore(CarriedStore):
    """This computer's side of a call whose small parts go through the hub
    (its store the hub's): what is carried, as CarriedStore has it; a result
    its report brought, from the reports; the rest in behind, the store."""

    def __init__(self, client, name, behind):
        super().__init__(client)
        self.name, self.behind = name, behind

    def put(self, uri, payload):
        return super().put(uri, payload) if carries(uri) else self.behind.put(uri, payload)

    def get(self, uri):
        if carries(uri):
            return super().get(uri)
        found = _reported(self._reports.get(self.name, ()), uri)
        if found is not None:
            return found
        try:
            return self.behind.get(uri)
        except FileNotFoundError:
            # Not in the reports read, nor in the store: the reports of now
            # may bring it.
            self._reports[self.name] = self.client.latest_reports(self.name)
            found = _reported(self._reports[self.name], uri)
            if found is None:
                raise
            return found

    def put_file(self, uri, path):
        return super().put_file(uri, path) if carries(uri) else self.behind.put_file(uri, path)

    def get_file(self, uri, path):
        return super().get_file(uri, path) if carries(uri) else self.behind.get_file(uri, path)

    def tail(self, uri, size):
        return super().tail(uri, size) if carries(uri) else self.behind.tail(uri, size)

    def ls(self, prefix):
        return self.behind.ls(prefix)

    def delete(self, uri):
        if carries(uri):
            return super().delete(uri)
        return self.behind.delete(uri)

    def where(self, uri):
        return super().where(uri) if carries(uri) else self.behind.where(uri)


def _reported(views, uri):
    """The bytes of uri a result report among views brought, or None."""
    from zenthros.remote.call import RESULT_REPORT

    for view in reversed(views):
        entry = view.payload.get(RESULT_REPORT)
        if isinstance(entry, dict) and entry.get("uri") == uri and entry.get(BYTES_KEY):
            return base64.b64decode(entry[BYTES_KEY])
    return None


def pack(code, files, limit):
    """code, the job's gzipped tar, with files in it, up to limit bytes (None:
    no limit). What counts is what a job carries inline: a call's own files
    and arguments, its overlay. The SDK's core goes to a hub by its digest."""
    raw = io.BytesIO(gzip.decompress(code) if code else b"")
    out = io.BytesIO()
    with tarfile.open(fileobj=out, mode="w", format=tarfile.PAX_FORMAT) as tar:
        if code:
            with tarfile.open(fileobj=raw) as old:
                for member in old.getmembers():
                    tar.addfile(member, old.extractfile(member))
        for uri in sorted(files):
            info = tarfile.TarInfo(f"{FOLDER}/job/{uri[len(ROOT) + 1:]}")
            info.size, info.mode, info.mtime = len(files[uri]), 0o644, 0
            tar.addfile(info, io.BytesIO(files[uri]))
    packed = gzip.compress(out.getvalue(), mtime=0)
    if limit is not None and len(packed) > limit:
        raise errors.ValidationError(f"this call's own files and arguments pack to {len(packed) >> 10} KiB, and with no "
                                     f"bucket a job carries {limit >> 10} KiB of them at most. Give it a bucket "
                                     f"({NEEDS_A_BUCKET}), or pass code_dir= a smaller directory and large data by URI")
    return packed
