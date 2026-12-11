# SPDX-License-Identifier: Apache-2.0

"""setuptools' build_py, and the SDK's core as a call ships it: the tarball
zenthros.remote.bundle packs, made once here from the files the wheel
carries, so no call packs it (95 ms on every call, 2026-12-05). An editable
install packs it once per process instead (bundle.core_code)."""

import os
import sys

from setuptools.command.build_py import build_py


class BuildPy(build_py):
    def run(self):
        super().run()
        if getattr(self, "editable_mode", False):
            return
        # The package as the wheel carries it, with no bytecode beside it:
        # what is under build_lib is what the wheel ships.
        sys.path.insert(0, self.build_lib)
        sys.dont_write_bytecode, writes = True, sys.dont_write_bytecode
        try:
            from zenthros.remote import bundle

            packed = bundle.pack_core()
            target = os.path.join(self.build_lib, *bundle.CORE_DATA)
        finally:
            sys.dont_write_bytecode = writes
            sys.path.remove(self.build_lib)
        os.makedirs(os.path.dirname(target), exist_ok=True)
        with open(target, "wb") as handle:
            handle.write(packed)
