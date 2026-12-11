# SPDX-License-Identifier: Apache-2.0

"""make wheel-check: build the wheel, install it alone, and import all of it.

An editable install imports from the source tree, so a module the wheel
does not carry (pipeline.py, 2026-11-06) passed every test. Here the wheel
is installed in a throwaway venv outside the repository and checked with
`python -I`, which never puts the current directory on sys.path.
"""

import os
import pathlib
import subprocess
import sys
import tempfile
import zipfile

SDK = pathlib.Path(__file__).resolve().parents[1]
UV = os.environ.get("UV", "uv")
CORE_DATA = ("zenthros", "_data", "core.tar.gz")

PROBE = """
import importlib, pkgutil, sys, zenthros
assert not zenthros.__file__.startswith(sys.argv[1]), zenthros.__file__
names = [m.name for m in pkgutil.walk_packages(zenthros.__path__, "zenthros.") if not m.name.endswith(".__main__")]
for name in names:
    importlib.import_module(name)
print(len(names), "modules of zenthros import from the wheel")
"""

# The core a call ships is the one the wheel carries (build_core.py), the
# bytes packing the installed files gives: the digest the machine checks.
CORE = """
import os
from zenthros.remote import bundle
carried = os.path.join(bundle.SDK_DIR, *bundle.CORE_DATA)
assert os.path.isfile(carried), carried
assert bundle.core_code() == bundle.pack_core(), "the wheel's core is not what its files pack"
"""


def run(*args: str, **kw) -> None:
    subprocess.run(args, check=True, **kw)


def main() -> int:
    with tempfile.TemporaryDirectory(prefix="zenthros-wheel-") as tmp:
        out = pathlib.Path(tmp)
        run(sys.executable, "-m", "build", "--wheel", "--outdir", str(out / "dist"), str(SDK), stdout=subprocess.DEVNULL)
        (wheel,) = (out / "dist").glob("zenthros-*.whl")
        names = set(zipfile.ZipFile(wheel).namelist())
        shipped = {n for n in names if n.endswith(".py")}
        source = {p.relative_to(SDK).as_posix() for p in (SDK / "zenthros").rglob("*.py") if "__pycache__" not in p.parts}
        # What the code reads beside itself: the skill and its reference too.
        data = {p.relative_to(SDK).as_posix() for p in (SDK / "zenthros" / "_data").rglob("*")
                if p.is_file() and "__pycache__" not in p.parts}
        missing = sorted((source - shipped) | (data - names) | ({"/".join(CORE_DATA)} - names))
        if missing:
            print("the wheel lacks:", *missing, sep="\n  ")
            return 1
        venv = out / "venv"
        run(UV, "venv", "--quiet", "--python", sys.executable, str(venv))
        python = str(venv / "bin" / "python")
        run(UV, "pip", "install", "--quiet", "--python", python, f"{wheel}[s3,gcs,seal]")
        run(python, "-I", "-c", PROBE, str(SDK), cwd=tmp)
        run(python, "-I", "-c", CORE, cwd=tmp)
        run(str(venv / "bin" / "zenthros"), "--help", cwd=tmp, stdout=subprocess.DEVNULL)
        skills = out / "skills"
        run(str(venv / "bin" / "zenthros"), "agent", "skill", "--to", str(skills), cwd=tmp, stdout=subprocess.DEVNULL)
        written = sorted(p.relative_to(skills / "zenthros").as_posix() for p in (skills / "zenthros").rglob("*.md"))
        if "SKILL.md" not in written or not any(name.startswith("reference/") for name in written):
            print("zenthros agent skill from the wheel wrote:", *written, sep="\n  ")
            return 1
        print(f"{wheel.name}: {len(shipped)} modules and {len(data)} data files, every module imports, "
              f"zenthros --help runs, zenthros agent skill writes {len(written)} files")
    return 0


if __name__ == "__main__":
    sys.exit(main())
