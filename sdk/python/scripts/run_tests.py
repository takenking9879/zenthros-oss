# SPDX-License-Identifier: Apache-2.0

"""make test: the unit suite under DIR, each file in a process of its own,
PROCESSES at once; then one summary, and how many tests skipped for each
reason.

A package missing from whichever interpreter ran the tests used to skip
about 30 of them without anyone seeing it; the reasons printed here make
each skip visible.
"""

import collections
import io
import multiprocessing
import os
import shutil
import sys
import tempfile
import time
import unittest
from concurrent.futures import ProcessPoolExecutor, as_completed

PROCESSES = 8
# A file whose tests take turns at sockets, processes and idles, in this many
# processes of its own: alone it took as long as all the others together.
PARTS = {"test_kept.py": 5}

# The person's own machine caches (zenthros.remote.envs.cache_root without
# ZENTHROS_ENV_CACHE): a test that runs the runner with an environment of its
# own wrote its projects' code there.
PERSONS_CACHE = os.path.join(os.path.expanduser("~"), ".cache", "zenthros", "envs")


def _entries(root):
    found = set()
    for folder, dirs, files in os.walk(root):
        found.update(os.path.join(folder, name) for name in dirs + files)
    return found


def _tests(suite):
    for test in suite:
        if isinstance(test, unittest.TestSuite):
            yield from _tests(test)
        else:
            yield test


def _run_file(start, name, part=0):
    """The tests of one file (one of its PARTS), as discover finds them from start, with the
    process's own machine caches and temp folder, removed after it: what a
    test leaves there (an input a call fetched) goes with the file. What the
    parent needs of the result."""
    root = tempfile.mkdtemp(prefix="zenthros-test-")
    os.environ["TMPDIR"] = tempfile.tempdir = root
    os.environ["ZENTHROS_ENV_CACHE"] = os.path.join(root, "envs")
    os.mkdir(os.environ["ZENTHROS_ENV_CACHE"])
    try:
        suite = unittest.defaultTestLoader.discover(start, pattern=name, top_level_dir=start)
        if name in PARTS:
            suite = unittest.TestSuite(list(_tests(suite))[part::PARTS[name]])
        out = io.StringIO()
        began = time.monotonic()
        result = unittest.TextTestRunner(stream=out, verbosity=1).run(suite)
        return {
            "name": name,
            "seconds": time.monotonic() - began,
            "run": result.testsRun,
            "failures": len(result.failures),
            "errors": len(result.errors),
            "expected_failures": len(result.expectedFailures),
            "unexpected_successes": len(result.unexpectedSuccesses),
            "skipped": [reason for _, reason in result.skipped],
            "ok": result.wasSuccessful(),
            "output": out.getvalue(),
        }
    finally:
        shutil.rmtree(root, ignore_errors=True)


def main(start: str) -> int:
    # A test's output has the SDK's arrows, which a Windows pipe (cp1252) does
    # not: the first failed file ended the run with none of its reasons said.
    sys.stdout.reconfigure(errors="backslashreplace")
    files = sorted((entry for entry in os.scandir(start)
                    if entry.is_file() and entry.name.startswith("test") and entry.name.endswith(".py")),
                   key=lambda entry: (entry.name in PARTS, entry.stat().st_size), reverse=True)
    before = _entries(PERSONS_CACHE)
    began = time.monotonic()
    results = []
    context = multiprocessing.get_context("spawn")
    with ProcessPoolExecutor(PROCESSES, mp_context=context, max_tasks_per_child=1) as pool:
        for done in as_completed([pool.submit(_run_file, start, entry.name, part) for entry in files
                                  for part in range(PARTS.get(entry.name, 1))]):
            result = done.result()
            results.append(result)
            if not result["ok"]:
                print(f"\n=== {result['name']}\n{result['output']}", flush=True)
    took = time.monotonic() - began
    total = collections.Counter()
    for result in results:
        total.update({key: result[key] for key in
                      ("run", "failures", "errors", "expected_failures", "unexpected_successes")})
    skipped = [reason for result in results for reason in result["skipped"]]
    slowest = sorted(results, key=lambda result: result["seconds"], reverse=True)[:5]
    print("\n" + "-" * 70)
    print(f"Ran {total['run']} tests in {took:.3f}s ({len(files)} files, {PROCESSES} at once; slowest: "
          + ", ".join(f"{result['name']} {result['seconds']:.1f}s" for result in slowest) + ")")
    said = [f"{key}={total[key]}" for key in ("failures", "errors") if total[key]]
    said += [f"skipped={len(skipped)}"] if skipped else []
    said += [f"{key.replace('_', ' ')}={total[key]}" for key in ("expected_failures", "unexpected_successes")
             if total[key]]
    ok = all(result["ok"] for result in results)
    print(("OK" if ok else "FAILED") + (f" ({', '.join(said)})" if said else ""))
    written = sorted(_entries(PERSONS_CACHE) - before)
    if written:
        print(f"\nthe tests wrote to {PERSONS_CACHE} (keep ZENTHROS_ENV_CACHE in the environment a runner gets):",
              *written[:10], sep="\n  ")
        return 1
    reasons = collections.Counter(skipped)
    if reasons:
        print(f"\nskipped {len(skipped)}, by reason:")
        for reason, count in reasons.most_common():
            print(f"  {count:4d}  {reason}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))
