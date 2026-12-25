# SPDX-License-Identifier: Apache-2.0

"""What a copy of the SDK needs to build, in one place: scripts/copy-source.sh.
install/build-sdk.sh, the lab's ML machine image and the AWS demo's wheel build
from that copy. The core's build hook (build_core.py) joined the build on
2026-12-05 and only build-sdk.sh copied it: the ML machine image did not build
(the MS-A2, 2026-12-06)."""

import os
import subprocess
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path

from zenthros.remote import bundle

from support import have

SDK = Path(__file__).resolve().parents[1]
ROOT = SDK.parents[1]
COPY = SDK / "scripts" / "copy-source.sh"


class SourceCopy(unittest.TestCase):
    @unittest.skipIf(os.name == "nt", "a wheel is built with bash, on Linux or macOS")
    @unittest.skipUnless(have("build"), "it builds a wheel: make -C sdk/python env")
    def test_a_copy_builds_the_wheel_with_its_core(self):
        with tempfile.TemporaryDirectory() as work:
            subprocess.run(["bash", str(COPY), f"{work}/src"], check=True)
            self.assertEqual(sorted(p.name for p in Path(work, "src").rglob("__pycache__")), [], "caches copied")
            subprocess.run([sys.executable, "-m", "build", "-q", "--wheel", "--no-isolation", "--outdir", f"{work}/dist",
                            f"{work}/src"], check=True, capture_output=True)
            wheel = next(Path(work, "dist").glob("zenthros-*.whl"))
            with zipfile.ZipFile(wheel) as carried:
                self.assertIn("/".join(bundle.CORE_DATA), carried.namelist())

    def test_no_script_copies_the_sdk_by_a_list_of_its_own(self):
        listed = subprocess.run(["git", "-C", str(ROOT), "ls-files", "-co", "--exclude-standard", "*.sh"],
                                check=True, capture_output=True, text=True).stdout.split()
        own = []
        for name in listed:
            path = ROOT / name
            if path == COPY or not path.is_file():
                continue
            for number, line in enumerate(path.read_text().splitlines(), 1):
                if "pyproject.toml" in line and any(word in line.split() for word in ("cp", "for", "tar")):
                    own.append(f"{name}:{number}: {line.strip()}")
        self.assertEqual(own, [], "copy the SDK with scripts/copy-source.sh")
        for name in ("install/build-sdk.sh", "operator/test/cluster/floci/guest-ml/build.sh",
                     "sdk/python/examples/remote/stage_sdk.sh"):
            # The public repository has build-sdk.sh alone.
            if (ROOT / name).exists():
                self.assertIn("scripts/copy-source.sh", (ROOT / name).read_text(), name)


if __name__ == "__main__":
    unittest.main()
