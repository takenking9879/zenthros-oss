# SPDX-License-Identifier: Apache-2.0

"""What the wheel ships (zenthros/, its _data) says what the code does, not how
it came to be: no audit or review IDs, no dated notes, no numbers of a lab's
findings, no machine or person of ours, no test of ours. help(zenthros.get)
is read by users; their editors show every docstring."""

import re
import unittest
from pathlib import Path

PACKAGE = Path(__file__).resolve().parents[1] / "zenthros"

HISTORY = re.compile(
    r"audit 20\d\d|post-fix review|\b(AUD|SEC|SDK|NEW)-\d+\b|\bR-\d+\b|\bI\.7\b|\bT9A\b"  # IDs of our reviews
    r"|\(20\d\d-\d\d-\d\d\)|measured 20\d\d|\(lab,|\bthe lab\b|\bthe lab's\b|observaciones|\bwave \d"  # dated notes, the lab
    r"|\s\((\d{1,2}\.\d|\d{1,2})\)([.:;]|\"\"\"|$)"  # a lab finding by its number
    r"|\b(taxi|caja|ms-a2|takenking)\b"  # our machines and people
    r"|tests?/test_[a-z_]+\.py|\btest_[a-z_]+_parity\w*|\btest_layers\b",  # our tests
    re.IGNORECASE)


class ShippedTextTest(unittest.TestCase):
    def test_shipped_files_name_no_history_of_ours(self):
        found = []
        for path in sorted(PACKAGE.rglob("*")):
            if path.suffix not in (".py", ".md", ".sh", ".html") or "__pycache__" in path.parts:
                continue
            rel = path.relative_to(PACKAGE.parent).as_posix()
            for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
                if HISTORY.search(line):
                    found.append(f"{rel}:{number}: {line.strip()[:110]}")
        self.assertEqual(found, [], f"{len(found)} lines:\n" + "\n".join(found))


if __name__ == "__main__":
    unittest.main()
