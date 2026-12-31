from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from creeperman.model import SCHEMA, digest_parts, load_material, parse_material


def document():
    return {
        "schema": SCHEMA,
        "material": {
            "id": "source-1",
            "sha256": "",
            "version": "v1",
            "kind": "directory",
            "channel": "ordinary",
            "origin_url": None,
            "custodian": "local",
            "license": "test",
            "extraction_method": "manual-test",
            "metadata": {},
        },
        "parts": [{"id": "p1", "locator": {"page": 1}, "text": "alpha.org"}],
        "contexts": [
            {"id": "issue", "at": {"page": 1}, "years": [1999], "meaning": "issue", "basis_ref": "cover"}
        ],
        "mentions": [
            {
                "id": "m1",
                "part": "p1",
                "start": 0,
                "end": 9,
                "raw": "alpha.org",
                "form": "bare",
                "website": True,
                "website_at": {"page": 1},
                "evidence_type": "directory",
                "context_ids": ["issue"],
                "tld_basis": None,
            }
        ],
    }


class MaterialTests(unittest.TestCase):
    def test_round_trip_and_stable_digest(self):
        material = parse_material(document())
        self.assertEqual((1999,), material.contexts[0].years)
        self.assertEqual("alpha.org", material.mentions[0].raw)
        self.assertEqual(64, len(digest_parts(material.parts)))

    def test_complete_content_digest_is_verified(self):
        data = document()
        material = parse_material(data)
        data["material"]["sha256"] = digest_parts(material.parts)
        data["material"]["metadata"] = {"content_complete": True}
        self.assertEqual(data["material"]["sha256"], parse_material(data).source.sha256)
        data["parts"][0]["text"] = "tampered.org"
        with self.assertRaisesRegex(ValueError, "digest mismatch"):
            parse_material(data)

    def test_load_material_reads_utf8_json(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "material.json"
            path.write_text(json.dumps(document()), encoding="utf-8")
            self.assertEqual("source-1", load_material(path).source.id)

    def test_unknown_context_is_rejected_at_input_boundary(self):
        data = document()
        data["mentions"][0]["context_ids"] = ["missing"]
        with self.assertRaisesRegex(ValueError, "unknown mention context"):
            parse_material(data)


if __name__ == "__main__":
    unittest.main()
