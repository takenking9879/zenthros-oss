# SPDX-License-Identifier: Apache-2.0

"""What travels with a call: the pickled call, the project's files and the
SDK's core, and the versions the machine checks before it unpickles.

The SDK's core rides inline in the job (the runner needs it to start); a
function's project files go to the store once, named by their SHA-256,
and the call pins {uri, sha256}: a job, and each of its fan-out children,
carries a reference instead of the project.

The project's files are its .py files and the small files beside them (a
run.sh, a conf/train.yaml), without what a .gitignore or .zenthrosignore
in any folder excludes (gitignore syntax, as git reads them), hidden files,
credentials (*.env, keys, kubeconfigs, Terraform variables and state, cloud
credential JSON) unless an ignore file re-includes them with "!", or a data/
directory that is not a Python package.

cloudpickle ties both ends to one Python minor version: the runner refuses a
call pickled by another one before it unpickles anything.
"""

import collections
import fnmatch
import functools
import gzip
import hashlib
import io
import os
import re
import sys
import tarfile
import time
import types

from zenthros import errors, ignore

# The controller bounds source.inline at 512 KiB of base64: 384 KiB of tarball.
MAX_CODE_BYTES = 360 << 10
# A function's project goes by reference, through the store: bounded so a
# code_dir that holds data is refused, not uploaded on every run.
MAX_STORED_CODE_BYTES = 64 << 20
# A call this big is data that should have gone by reference.
WARN_CALL_BYTES = 50 << 20
SKIP_DIRS = {"__pycache__", "node_modules", "site-packages", "venv", "env", "build", "dist"}
# A file other than .py travels only under this size: a config or a script,
# not a dataset or a checkpoint.
MAX_FILE_BYTES = 256 << 10
# More files than these are no project: a home folder, a disk.
MAX_FILES = 20_000
# Data directories are walked only when they are a Python package.
DATA_DIRS = {"data"}
IGNORE_FILES = (".gitignore", ".zenthrosignore")
# The SDK's core: the runner and the job protocol, without the training and
# data libraries, which come from the machine.
CORE_PACKAGES = ("", "core", "jobs", "remote")
# Not used on the machine.
CORE_EXCLUDED = {"zenthros/config.py", "zenthros/jobs/fake.py", "zenthros/jobs/local.py", "zenthros/cache.py",
                 "zenthros/pipeline.py", "zenthros/identity.py", "zenthros/reach.py"}
SDK_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def cloudpickle():
    # Imported when a call is made: `import zenthros` stays stdlib-only.
    import cloudpickle as module

    return module


def python_version():
    return "%d.%d" % sys.version_info[:2]


def same_minor(there):
    """What to do about a call pickled by another minor than `there`'s, where
    it runs (cloudpickle unpickles with the minor it was pickled by): a
    template refused before it is made, and a machine that finds it after."""
    return f"run this from Python {there} (a venv: uv venv --python {there}), or run a command"


@functools.cache
def _owners():
    """Top-level module -> its distributions, read once per process: a
    package installed after the first call is not named in the caller's
    packages (only the machine's drift note misses it)."""
    from importlib import metadata

    try:
        return metadata.packages_distributions()
    except Exception:  # a broken dist's metadata: nothing to compare with
        return {}


@functools.cache
def _version(dist):
    from importlib import metadata

    try:
        return metadata.version(dist)
    except metadata.PackageNotFoundError:
        return None


def canonical_name(dist):
    """A distribution's name as pip compares names: case and runs of -, _
    and . do not count (PEP 503)."""
    return re.sub(r"[-_.]+", "-", dist).lower()


def _requires(dist):
    """What dist requires, by canonical name, but for its extras."""
    from importlib import metadata

    try:
        requires = metadata.requires(dist) or []
    except metadata.PackageNotFoundError:
        return []
    return [canonical_name(re.match(r"[A-Za-z0-9._-]+", each).group()) for each in requires if "extra ==" not in each]


@functools.cache
def sdk_distributions():
    """The SDK's own distributions, by canonical name: zenthros and what it
    requires (not its extras). They are not the caller's to find on the
    machine: the core travels with the call, cloudpickle in the runner's
    packages (RUNNER_PACKAGES_ENV), and the rest only this side uses."""
    return frozenset({"zenthros", *_requires("zenthros")})


@functools.cache
def _kernel_distributions():
    """A notebook's kernel and all it requires, by canonical name: loaded in
    every notebook, and nothing its author chose."""
    found, left = set(), ["ipykernel"]
    while left:
        dist = left.pop()
        if dist not in found:
            found.add(dist)
            left += _requires(dist)
    return frozenset(found)


def loaded_packages():
    """name -> version of the distributions behind the non-stdlib modules
    loaded now, but the SDK's own and a notebook's kernel's: what the call may
    need on the other side."""
    owners = _owners()
    stdlib = getattr(sys, "stdlib_module_names", frozenset())
    ours = sdk_distributions() | (_kernel_distributions() if "ipykernel" in sys.modules else frozenset())
    found = {}
    for module in list(sys.modules):
        top = module.partition(".")[0]
        if not top or top.startswith("_") or top in stdlib:
            continue
        for dist in owners.get(top, []):
            if dist not in found and canonical_name(dist) not in ours and _version(dist) is not None:
                found[dist] = _version(dist)
    return found


def package_of(module):
    """The package that brings a top-level module, as installed here (sklearn:
    scikit-learn), or ""."""
    return next(iter(_owners().get(module, [])), "")


@functools.cache
def _installed_roots():
    import site
    import sysconfig

    roots = {sysconfig.get_path(name) for name in ("stdlib", "platstdlib", "purelib", "platlib")}
    roots.update(site.getsitepackages())
    roots.add(site.getusersitepackages())
    return [os.path.realpath(r) for r in roots if r]


def is_project_module(module):
    """A module of the caller's own code: a file outside the interpreter's
    library and site-packages. The machine cannot import it by name unless
    code_dir carried it, so its functions are pickled by value."""
    path = getattr(module, "__file__", None)
    if not path or getattr(module, "__name__", "") == "__main__":
        return False
    path = os.path.realpath(path)
    return not any(path == root or path.startswith(root + os.sep) for root in _installed_roots())


def dumps(fn, value):
    """cloudpickle value. fn's module (a function's, or a Task's class's) goes
    by value when it is the caller's own code, for this pickle only."""
    pickler = cloudpickle()
    module = sys.modules.get(getattr(fn, "__module__", None) or "")
    # A module the caller registered stays theirs: cloudpickle raises nothing
    # for one registered twice, and unregistering it here would undo theirs.
    registered = (module is not None and is_project_module(module)
                  and module.__name__ not in pickler.list_registry_pickle_by_value())
    if registered:
        pickler.register_pickle_by_value(module)
    try:
        out = io.BytesIO()
        _pickler_that_names_files()(out).dump(value)
        return out.getvalue()
    finally:
        if registered:
            pickler.unregister_pickle_by_value(module)


@functools.cache
def _pickler_that_names_files():
    """cloudpickle's Pickler, keeping the file each function is written in.
    From 3.1.3 it names them all "<dynamic-code>", and a traceback of the
    machine's then says no file of the caller's."""
    module = cloudpickle()
    reduce_code = module.Pickler.dispatch_table[types.CodeType]

    def with_its_file(code):
        make, args = reduce_code(code)
        return make, tuple(code.co_filename if isinstance(arg, str) and arg == "<dynamic-code>" else arg for arg in args)

    class Pickler(module.Pickler):
        dispatch_table = collections.ChainMap({types.CodeType: with_its_file}, module.Pickler.dispatch_table)

        def reducer_override(self, obj):
            if isinstance(obj, type) and not module.cloudpickle._should_pickle_by_reference(obj):
                _named_by_what_it_is(module.cloudpickle, obj)
            return super().reducer_override(obj)

    return Pickler


def _named_by_what_it_is(tracker, cls):
    """Have cloudpickle know cls by its name and its code, not by a number of
    this process: a class loaded for one program is the same one for the next
    (an Enum's member it is given is the one it compares with), and so is a
    result's type for the program that reads it."""
    from zenthros import cache

    if cls in tracker._DYNAMIC_CLASS_TRACKER_BY_CLASS or "<locals>" in cls.__qualname__:
        return
    name = cache.code_digest(cls)
    with tracker._DYNAMIC_CLASS_TRACKER_LOCK:
        tracker._DYNAMIC_CLASS_TRACKER_BY_CLASS[cls] = name
        tracker._DYNAMIC_CLASS_TRACKER_BY_ID[name] = cls  # the newest: a notebook's cell run again


def _ignore_rules(folder, here):
    """[(pattern, negated, directory_only, anchored, here)] from folder's
    ignore files, in order; here is folder's path in the bundle, and its
    rules apply under it alone, as git reads a .gitignore in a folder."""
    rules = []
    for name in IGNORE_FILES:
        try:
            with open(os.path.join(folder, name), encoding="utf-8") as handle:
                lines = handle.read().splitlines()
        except OSError:
            continue
        for line in lines:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            negated = line.startswith("!")
            line = line[1:] if negated else line
            directory_only = line.endswith("/")
            line = line.rstrip("/")
            # A slash at the start or in the middle anchors the pattern to
            # the folder; **/ matches at any depth.
            anchored = "/" in line
            while line.startswith("**/"):
                line, anchored = line[3:], "/" in line[3:]
            line = line.lstrip("/")
            if line:
                rules.append((line, negated, directory_only, anchored, here))
    return rules


def _ignored(relative, is_dir, rules):
    """The rule that leaves relative out, or None: the last rule that
    matches it decides."""
    deciding = None
    for rule in rules:
        pattern, negated, directory_only, anchored, here = rule
        if (directory_only and not is_dir) or not relative.startswith(here):
            continue
        inside = relative[len(here):]
        if fnmatch.fnmatchcase(inside if anchored else inside.rsplit("/", 1)[-1], pattern):
            deciding = None if negated else rule
    return deciding


# Rules every project starts with; an ignore file's "!" takes one back.
_CREDENTIAL_RULES = [(pattern, False, False, False, "") for pattern in ignore.CREDENTIALS]
_NOT_CODE_RULES = [(pattern, False, False, False, "") for pattern in ignore.NOT_CODE]


def _project_files(root, left_out=None):
    """{path in the bundle: file} for the files under root that travel.
    left_out, a list, gets the notebooks and data the defaults kept home."""
    # Each folder's rules after its parents', so they decide over them.
    rules_of = {root: [*_CREDENTIAL_RULES, *_NOT_CODE_RULES]}
    found = {}
    for current, dirs, names in os.walk(root):
        here = os.path.relpath(current, root).replace(os.sep, "/")
        here = "" if here == "." else here + "/"
        rules = rules_of.pop(current) + _ignore_rules(current, here)
        dirs[:] = sorted(
            d for d in dirs
            if not d.startswith(".") and d not in SKIP_DIRS and not _ignored(here + d, True, rules)
            and (d not in DATA_DIRS or os.path.isfile(os.path.join(current, d, "__init__.py"))))
        rules_of.update((os.path.join(current, d), rules) for d in dirs)
        for filename in sorted(names):
            path = os.path.join(current, filename)
            if filename.startswith(".") or not os.path.isfile(path):
                continue
            rule = _ignored(here + filename, False, rules)
            if rule:
                if left_out is not None and rule in _NOT_CODE_RULES:
                    left_out.append(here + filename)
                continue
            if os.path.islink(path) and not os.path.realpath(path).startswith(os.path.realpath(root) + os.sep):
                continue  # a link out of the project is not the project's
            if not filename.endswith(".py") and os.path.getsize(path) > MAX_FILE_BYTES:
                continue
            found[here + filename] = path
        if len(found) > MAX_FILES:
            raise errors.ValidationError(f"{root} goes with the call, and has over {MAX_FILES:,} files: run it from your "
                                         "project's folder, or name that folder with code_dir= (code_dir=\"\" sends none)")
    return found


def import_roots(root):
    """The caller's sys.path entries inside root, relative to it, in order:
    `python src/train.py` puts src/ on sys.path and train imports its
    siblings as top-level modules. The machine has only the unpacked root on
    sys.path unless the runner puts these back."""
    if not root:
        return []
    root = os.path.realpath(root)
    found = []
    for entry in sys.path:
        path = os.path.realpath(entry or os.getcwd())
        if path == root or not path.startswith(root + os.sep) or not os.path.isdir(path):
            continue
        relative = os.path.relpath(path, root).replace(os.sep, "/")
        if relative not in found:
            found.append(relative)
    return found


def sdk_files():
    """The SDK's core as bundle paths."""
    package = os.path.join(SDK_DIR, "zenthros")
    found = {}
    for sub in CORE_PACKAGES:
        folder = os.path.join(package, sub)
        for filename in sorted(os.listdir(folder)):
            name = "/".join(p for p in ("zenthros", sub, filename) if p)
            if filename.endswith(".py") and name not in CORE_EXCLUDED:
                found[name] = os.path.join(folder, filename)
    return found


def project_files(root):
    """{path in the bundle: file} for root's files that travel; {} without root."""
    return _project_files(os.path.abspath(root)) if root else {}


def left_out_once(root):
    """The notebooks and data under root a call leaves out of its code, the
    first time this process asks about root; [] after, and without root."""
    if not root or os.path.abspath(root) in _TOLD:
        return []
    _TOLD.add(os.path.abspath(root))
    left_out = []
    _project_files(os.path.abspath(root), left_out)
    return left_out


# The roots whose left-out files this process already said.
_TOLD = set()


def pack_code(root=None, ship_sdk=True, limit=MAX_CODE_BYTES):
    """The project's files under root, plus the SDK's core under zenthros/,
    as a gzipped tarball. The bytes depend on paths and contents only, so the same
    tree always packs the same.

    The machine has the SDK's core first on the job's PYTHONPATH, so the SDK
    shipped here is the one that runs, whatever the machine has installed:
    caller and runner never disagree on the call's format."""
    files = project_files(root)
    if ship_sdk and not files:
        return core_code()
    if ship_sdk and not any(path.startswith("zenthros/") for path in files):
        files.update(sdk_files())
    return _as_packed("inline", limit, files, lambda: _pack(files, limit, root), lambda _: False)[1]


# Where a wheel carries the SDK's core, packed at its build (build_core.py).
CORE_DATA = ("zenthros", "_data", "core.tar.gz")


def pack_core():
    """The SDK's core, packed from its files."""
    return _pack(sdk_files(), MAX_CODE_BYTES, None)


@functools.cache
def core_code():
    """The SDK's core as a call ships it: the tarball the wheel carries, or,
    in an editable install, packed once per process. Packed on every call,
    it was 95 ms of each."""
    try:
        with open(os.path.join(SDK_DIR, *CORE_DATA), "rb") as handle:
            return handle.read()
    except FileNotFoundError:
        return pack_core()


def _pack(files, limit, root, executable=None):
    """files {name: path} as a tar.gz with no dates or owners; executable(name)
    says which go +x (None: none do). What a job carries inline is packed as
    small as it goes; a project the store keeps, fast: each call packs it to
    know its digest, and a few percent more bytes travel once."""
    raw = io.BytesIO()
    with tarfile.open(fileobj=raw, mode="w", format=tarfile.PAX_FORMAT) as tar:
        for name in sorted(files):
            with open(files[name], "rb") as handle:
                data = handle.read()
            info = tarfile.TarInfo(name)
            x = executable is not None and executable(name)
            info.size, info.mode, info.mtime = len(data), 0o755 if x else 0o644, 0
            tar.addfile(info, io.BytesIO(data))
    packed = gzip.compress(raw.getvalue(), compresslevel=9 if limit == MAX_CODE_BYTES else 1, mtime=0)
    if len(packed) > limit:
        where = "a job carries inline" if limit == MAX_CODE_BYTES else "a call stores"
        raise errors.ValidationError(
            f"the files under {root} pack to {len(packed)} bytes, over the {limit} {where}; pass "
            "code_dir= a smaller directory (list data in .zenthrosignore), or code_dir=None")
    return packed


def _packed_project(root):
    files = project_files(root)
    return _pack(files, MAX_STORED_CODE_BYTES, root) if files else None


def project_digest(root, files=None):
    """The digest store_project would store root's project under, or "". files:
    only these of its files."""
    files = project_files(root) if files is None else files
    return _as_packed("cached", None, files, lambda: _pack(files, MAX_STORED_CODE_BYTES, root), lambda _: True)[0] if files else ""


def store_project(root, store, base):
    """{uri, sha256} of root's project files, stored at
    <base>/code/<sha256>.tar.gz; None when nothing under root travels."""
    files = project_files(root)
    return store_packed(files, lambda: _pack(files, MAX_STORED_CODE_BYTES, root), store, base) if files else None


def store_packed(files, pack, store, base, modes=None):
    """{uri, sha256} of files {name: path} as pack() makes one tarball of them,
    stored at <base>/code/<sha256>.tar.gz: not sent again where this process
    already put it, through whichever store object, when the store lasts
    (BlobStore.lasts)."""
    def uri_of(digest):
        return f"{base}/code/{digest}.tar.gz"

    # Nothing removes <base>/code/, and the name is the content's digest.
    digest, packed = _as_packed("stored", modes, files, pack, lambda digest: store.where(uri_of(digest)) in _STORED)
    uri = uri_of(digest)
    if store.where(uri) not in _STORED:
        store.put(uri, packed)
        if store.lasts(uri):
            _STORED.add(store.where(uri))
    return {"uri": uri, "sha256": digest}


def _as_packed(kind, how, files, pack, there):
    """(digest, bytes) of files {name: path} as pack() makes one tarball of
    them. The same files pack to the same bytes, how being the rest of what
    pack() goes by: those of the last time, unchanged since, are not read
    again. The bytes are kept while a job could carry them; of a larger one
    they are None when there(digest) says that nobody needs them."""
    from zenthros import identity

    before, read_at = {name: identity.stat_of(path) for name, path in files.items()}, time.time_ns()
    state, kept = (how, files, before), _PACKED.get(kind)
    if kept and kept[0] == state and (kept[2] is not None or there(kept[1])):
        return kept[1:]
    packed = pack()
    digest = hashlib.sha256(packed).hexdigest()
    if all(identity.settled(stat, read_at) for stat in before.values()):
        _PACKED[kind] = state, digest, packed if len(packed) <= MAX_CODE_BYTES else None
    return digest, packed


# Where this process stored a project (BlobStore.where), and what it packed
# last of each kind: which files and how they were, the tarball's digest, and
# the tarball when it is small.
_STORED = set()
_PACKED = {}


def extract(packed, into):
    """Unpack a bundle under into: regular files and directories only, none
    outside it."""
    root = os.path.realpath(into)
    with tarfile.open(fileobj=io.BytesIO(packed), mode="r:gz") as tar:
        for member in tar.getmembers():
            target = os.path.realpath(os.path.join(root, member.name))
            if not target.startswith(root + os.sep) or not (member.isfile() or member.isdir()):
                raise errors.ValidationError(f"the code bundle holds {member.name!r}, which may not be unpacked")
            if member.isdir():
                os.makedirs(target, exist_ok=True)
                continue
            os.makedirs(os.path.dirname(target), exist_ok=True)
            with tar.extractfile(member) as source, open(target, "wb") as sink:
                sink.write(source.read())
            if member.mode & 0o100:
                os.chmod(target, 0o755)
