#!/usr/bin/env bash

# SPDX-License-Identifier: Apache-2.0

# Copy what the SDK's build needs, and nothing else (tests, examples, a local
# build/, caches), to DEST: install/build-sdk.sh, the lab's ML machine image
# and the AWS demo's wheel build from this copy. pyproject.toml's build hook,
# build_core.py, packs the core a call ships. Pinned by
# tests/test_source_copy.py.
#
#   bash sdk/python/scripts/copy-source.sh DEST
set -euo pipefail

SDK="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DEST="${1:?usage: copy-source.sh DEST}"
mkdir -p "${DEST}"
cp -r "${SDK}"/{pyproject.toml,README.md,LICENSE,MANIFEST.in,build_core.py,zenthros} "${DEST}/"
find "${DEST}" -name __pycache__ -type d -prune -exec rm -rf {} +
