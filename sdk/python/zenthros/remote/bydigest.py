# SPDX-License-Identifier: Apache-2.0

"""What this machine brought from the store, kept by its SHA-256 beside its
environments: a project's code, a file or a folder of upload=, a call's large
argument, a map's item. The next job that names those bytes reads them here,
and does not ask the store.

Every read is checked against its digest, wherever it came from. A file is
given as a copy: a function may write in its own. What is kept is the
Workspace's alone, as its environments are; what no job used for KEPT_SECONDS
goes, and so does the oldest when all of it passes a SHARE of the disk. A
place that goes with its job (a Kubernetes pod) keeps nothing, and a disk that
takes no more changes nothing for the call: its bytes come from the store."""

import contextlib
import hashlib
import os
import shutil
import threading
import time

from zenthros import errors
from zenthros.core.storage import is_partial, partial_path
from zenthros.remote import envs

KEPT_SECONDS = 7 * 86400
SHARE = 0.1
# How much of its share it is left with when the oldest had to go: with only
# what the next one needs, each one after would look at every file again.
LEFT_FULL = 0.9
# How long a write that never ended is left alone.
PARTIAL_SECONDS = 3600
_TURN = ".turn-"
_CHUNK = 1 << 20
# How many bytes this process may still keep before it looks at the disk again:
# a folder of many files is one look, not one for each.
_left = 0
_looking = threading.Lock()


def folder():
    return os.path.join(envs.cache_root(), "data")


def same(uri, seen, expected):
    """ValidationError unless uri's bytes, whose SHA-256 is seen, are the ones expected."""
    if seen != expected:
        raise errors.ValidationError(f"{uri} hashes to {seen[:12]}…, not to the {expected[:12]}… that was sent: "
                                     "it changed in the store")


def read(uri, sha256, bring):
    """The bytes of digest sha256: the ones kept here, or bring()'s from uri."""
    with _turn(sha256):
        with contextlib.suppress(OSError):
            with open(_path(sha256), "rb") as handle:
                raw = handle.read()
            if hashlib.sha256(raw).hexdigest() == sha256:
                os.utime(_path(sha256))  # used now: its KEPT_SECONDS start again
                return raw
        raw = bring()
        same(uri, hashlib.sha256(raw).hexdigest(), sha256)

        def write(partial):
            with open(partial, "wb") as out:
                out.write(raw)

        _keep(sha256, len(raw), write)
    return raw


def fetch(uri, sha256, store, path):
    """The object at uri, of digest sha256, as a file at path."""
    with _turn(sha256):
        with contextlib.suppress(OSError):
            if _copied(_path(sha256), path) == sha256:
                os.utime(_path(sha256))
                return
        store.get_file(uri, path)
        with open(path, "rb") as handle:
            same(uri, hashlib.file_digest(handle, "sha256").hexdigest(), sha256)
        _keep(sha256, os.path.getsize(path), lambda partial: shutil.copyfile(path, partial))


def _path(sha256):
    return os.path.join(folder(), sha256)


def _copied(source, target):
    """source copied to target, and the SHA-256 of what was copied."""
    digest = hashlib.sha256()
    with open(source, "rb") as whole, open(target, "wb") as copy:
        while chunk := whole.read(_CHUNK):
            digest.update(chunk)
            copy.write(chunk)
    return digest.hexdigest()


@contextlib.contextmanager
def _turn(sha256):
    """One job of this machine at a time brings the same bytes: the others
    find them here."""
    with contextlib.ExitStack() as turn:
        if envs.outlives_its_jobs():
            with contextlib.suppress(OSError):
                os.makedirs(folder(), exist_ok=True)
                # A file for every 256th of the digests: nothing has to remove them.
                turn.enter_context(envs._locked(os.path.join(folder(), _TURN + sha256[:2])))
        yield


def _keep(sha256, size, write):
    """Keep what write(path) leaves there, whole or not at all, when it fits."""
    if not envs.outlives_its_jobs():
        return
    with contextlib.suppress(OSError):
        if not _room(size):
            return
        partial = partial_path(_path(sha256))
        try:
            write(partial)
            os.replace(partial, _path(sha256))
        except OSError:
            os.remove(partial)


def _room(size):
    """Whether size bytes more may be kept."""
    global _left
    with _looking:
        if size > _left:
            _left = sweep(size)
        if size > _left:
            return False
        _left -= size
        return True


def sweep(size=0, now=None):
    """How many bytes more fit in this cache's share of the disk, once what is
    old went and, from the oldest on, what is in the way of size of them."""
    now = time.time() if now is None else now
    kept, used = [], 0
    with os.scandir(folder()) as entries:
        for entry in entries:
            if entry.name.startswith(_TURN):
                continue
            try:
                seen = entry.stat()
            except FileNotFoundError:  # another job's, whole now or swept
                continue
            if now - seen.st_mtime > (PARTIAL_SECONDS if is_partial(entry.name) else KEPT_SECONDS):
                with contextlib.suppress(OSError):
                    os.remove(entry.path)
                continue
            kept.append((seen.st_mtime, seen.st_size, entry.path))
            used += seen.st_size
    share = SHARE * (shutil.disk_usage(folder()).free + used)
    enough = share if used + size <= share else max(size, LEFT_FULL * share)
    for _, held, path in sorted(kept) if size <= share else ():
        if used + size <= enough:
            break
        with contextlib.suppress(OSError):
            os.remove(path)
        used -= held
    return max(0, int(share) - used)
