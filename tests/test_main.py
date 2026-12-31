from __future__ import annotations

import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

from creeperman.__main__ import main

ROOT = Path(__file__).resolve().parents[1]


class CommandTests(unittest.TestCase):
    def invoke(self, arguments: list[str]) -> tuple[int, dict]:
        output = io.StringIO()
        with redirect_stdout(output):
            status = main(arguments)
        return status, json.loads(output.getvalue())

    def test_magazine_is_new_once_then_replays_without_restatement(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            database = root / "nested" / "magazine.sqlite"
            exported = root / "export"
            arguments = [
                "process",
                str(ROOT / "examples" / "magazine.json"),
                "--baseline",
                str(ROOT / "examples" / "magazine-baseline.json"),
                "--db",
                str(database),
                "--out",
                str(exported),
            ]
            status, first = self.invoke(
                [*arguments, "--published-at", "1999-07-01T00:00:00Z"]
            )
            self.assertEqual(status, 0)
            self.assertEqual(first["new_host_years"], 1)
            self.assertEqual(first["new_eed"], "0.7101")
            self.assertEqual(
                [
                    item
                    for result in first["results"]
                    for item in result["added"]
                ],
                [{"host": "beta.org", "year": 2000}],
            )
            self.assertFalse(any(result["replayed"] for result in first["results"]))

            status, second = self.invoke(
                [*arguments, "--published-at", "2001-01-01T00:00:00Z"]
            )
            self.assertEqual(status, 0)
            self.assertEqual(second["new_host_years"], 0)
            self.assertEqual(second["new_eed"], "0")
            self.assertTrue(all(result["replayed"] for result in second["results"]))

            status, replayed = self.invoke(["replay", str(database), str(exported)])
            self.assertEqual(status, 0)
            self.assertTrue(replayed["ok"])
            self.assertEqual(replayed["checked"]["requests"], 6)
            self.assertEqual(
                (exported / "1999.txt").read_text(encoding="utf-8").splitlines(),
                ["alpha.org", "www.alpha.org"],
            )
            self.assertEqual(
                (exported / "2000.txt").read_text(encoding="utf-8").splitlines(),
                ["beta.org"],
            )


if __name__ == "__main__":
    unittest.main()
