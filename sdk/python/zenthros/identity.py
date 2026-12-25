# SPDX-License-Identifier: Apache-2.0

"""What a file or stored object is, without reading it each time. A digest of a
large file is kept with its size, mtime, ctime, inode and device, git's way:
tools can restore a size and an mtime, not a ctime, so `cp -p` and `touch -d`
give themselves away. Someone who controls this disk can still lie to it;
cache="strict" reads everything again.

An object in a bucket is known by what the bucket changes on every write (a
generation, an ETag), never by its size and date."""

import hashlib
import json
import os
import tempfile
import time
from pathlib import Path

from zenthros.artifact import sha256_of
from zenthros.core.storage import local_path, under

# This much of what is read together is read every time: it costs little, and
# nothing can lie.
ALWAYS_READ_BYTES = 64 << 20
# The files whose digest is kept: the newest read.
MEMO_FILES = 100_000
# A file written this close to the moment it was read may have changed in the
# same instant: its entry is not believed, and it is read again next time.
RECENT_NS = 2_000_000_000
CONTENT = "by content"
METADATA = "by the file's metadata"


def _memo_path():
    return Path(os.environ.get("XDG_CACHE_HOME") or Path.home() / ".cache") / "zenthros" / "file-digests.json"


def stat_of(path):
    """What a change of path's content changes."""
    seen = os.stat(path)
    return [seen.st_size, seen.st_mtime_ns, seen.st_ctime_ns, seen.st_ino, seen.st_dev]


def _load():
    try:
        return json.loads(_memo_path().read_text())
    except (OSError, ValueError):
        return {}


def _save(memo):
    path = _memo_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    handle, partial = tempfile.mkstemp(dir=path.parent, prefix=".file-digests.")
    with os.fdopen(handle, "w") as out:
        json.dump(memo, out)
    os.replace(partial, path)


def settled(seen, read_at):
    """Whether a file whose stat_of is seen was already old when it was read,
    at read_at. Two writes in one tick of the clock leave one ctime, so
    neither date alone would show the second."""
    return read_at - max(seen[1], seen[2]) >= RECENT_NS


def _believed(entry, seen):
    """A memo's digest may stand for the file: nothing about it moved since it
    was read."""
    return bool(entry) and entry["stat"] == seen and settled(seen, entry["read_at"])


def digests(paths, strict=False):
    """[(SHA-256, how it is known: CONTENT or METADATA)] of files read
    together: ALWAYS_READ_BYTES of them every time, the rest once while
    nothing about them moves."""
    memo, noted, left, found = None, False, ALWAYS_READ_BYTES, []
    for path in map(os.path.abspath, paths):
        seen = stat_of(path)
        if seen[0] < left:
            left -= seen[0]
            found.append((sha256_of(path), CONTENT))
            continue
        memo = _load() if memo is None else memo
        if not strict and _believed(memo.get(path), seen):
            found.append((memo[path]["sha256"], METADATA))
            continue
        read_at = time.time_ns()
        found.append((sha256_of(path), CONTENT))
        memo.pop(path, None)
        if stat_of(path) == seen:
            memo[path] = {"stat": seen, "sha256": found[-1][0], "read_at": read_at}
        noted = True
    if noted:
        _save(dict(list(memo.items())[-MEMO_FILES:]))
    return found


def file_digest(path, strict=False):
    """digests of one file."""
    return digests([path], strict)[0]


def _files_under(path):
    for directory, dirs, names in os.walk(path):
        dirs.sort()
        for name in sorted(names):
            yield os.path.join(directory, name)


def path_digest(path, strict=False):
    """(digest, how, {file: stat}) of a file or a whole folder, by content and
    the names under it. How is METADATA if any file was known that way."""
    if not os.path.isdir(path):
        return (*file_digest(path, strict), {os.path.abspath(path): stat_of(path)})
    files = list(_files_under(path))
    total, known = hashlib.sha256(), digests(files, strict)
    for found, (digest, _) in zip(files, known):
        total.update(f"{os.path.relpath(found, path).replace(os.sep, '/')}\0{digest}\n".encode())
    how = METADATA if any(this == METADATA for _, this in known) else CONTENT
    return total.hexdigest(), how, {found: stat_of(found) for found in files}


def changed(stats):
    """The files of path_digest's stats that are not what they were."""
    moved = []
    for path, was in stats.items():
        try:
            if stat_of(path) != was:
                moved.append(path)
        except OSError:
            moved.append(path)
    return moved


def object_identity(uri, store):
    """What the store says this object or prefix is now: a text that changes on
    any write. "" when it holds nothing, or does not say."""
    prefix = (local_path(uri) or str(uri)).rstrip("/")
    found = [item for item in store.ls(prefix) if under(item.uri, prefix)]
    if not found or not all(item.version for item in found):
        return ""
    if len(found) == 1 and found[0].uri == prefix:
        return found[0].version
    listed = "".join(f"{item.uri[len(prefix):]}\0{item.version}\n" for item in sorted(found, key=lambda i: i.uri))
    return hashlib.sha256(listed.encode()).hexdigest()
