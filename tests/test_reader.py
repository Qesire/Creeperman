from __future__ import annotations

import copy
import hashlib
import json
import unittest
from pathlib import Path
from unittest.mock import patch

import creeperman.reader as reader_module
from creeperman.model import load_material, parse_material
from creeperman.reader import read
from tests.support import acceptance

ROOT = Path(__file__).resolve().parents[1]


def make_mention(
    identifier: str,
    raw: str,
    *,
    form: str = "bare",
    website: bool | None = True,
    context_ids: tuple[str, ...] = ("issue",),
    part: str | None = None,
    start: int | None = 0,
    end: int | None = None,
    tld_basis: str | None = None,
) -> dict:
    return {
        "id": identifier,
        "part": part or identifier,
        "start": start,
        "end": len(raw) if end is None else end,
        "raw": raw,
        "form": form,
        "website": website,
        "website_at": {"entry": identifier},
        "evidence_type": "test_record",
        "context_ids": list(context_ids),
        "tld_basis": tld_basis,
    }


def make_document(
    mentions: list[dict],
    *,
    parts: list[dict] | None = None,
    contexts: list[dict] | None = None,
    channel: str = "ordinary",
    metadata: dict | None = None,
) -> dict:
    if contexts is None:
        contexts = [
            {
                "id": "issue",
                "at": {"edition": "1999-7"},
                "years": [1999],
                "meaning": "publication year applying to this website entry",
                "basis_ref": "masthead",
            }
        ]
    if parts is None:
        parts = [
            {
                "id": mention["part"],
                "locator": {"entry": mention["part"]},
                "text": mention["raw"],
            }
            for mention in mentions
        ]
    return {
        "schema": "creeperman.material.v1",
        "material": {
            "id": "reader-test-material",
            "sha256": "",
            "version": "v1",
            "kind": "test-document",
            "channel": channel,
            "origin_url": "https://original.invalid/item",
            "custodian": "local test custodian",
            "license": "test fixture",
            "extraction_method": "test transcription",
            "metadata": metadata or {},
        },
        "parts": parts,
        "contexts": contexts,
        "mentions": mentions,
    }


def fact_signatures(verdicts) -> list[tuple]:
    return sorted(
        (
            verdict.mention_id,
            verdict.raw,
            verdict.host,
            verdict.kind,
            verdict.years,
            verdict.scope,
            verdict.missing,
            verdict.reason,
        )
        for verdict in verdicts
    )


class ReaderTests(unittest.TestCase):
    @acceptance("D04", "D05", "S04")
    def test_magazine_example_reverse_and_layout_changes(self):
        path = ROOT / "examples" / "magazine.json"
        document = json.loads(path.read_text(encoding="utf-8"))
        original = list(read(load_material(path)))
        annual = [verdict for verdict in original if verdict.kind == "annual"]
        candidates = [verdict for verdict in original if verdict.kind == "candidate"]

        self.assertEqual(len(original), 6)
        self.assertEqual(
            sorted((verdict.mention_id, verdict.host, verdict.years) for verdict in annual),
            [
                ("alpha-page-10", "alpha.org", (1999,)),
                ("alpha-page-9", "alpha.org", (1999,)),
                ("beta-postnote", "beta.org", (2000,)),
                ("www-alpha-page-10", "www.alpha.org", (1999,)),
            ],
        )
        self.assertEqual(len(candidates), 2)
        contact = next(verdict for verdict in candidates if verdict.mention_id == "contact-alpha")
        retired = next(verdict for verdict in candidates if verdict.mention_id == "legacy-retirement")
        self.assertEqual(contact.raw, "editor@alpha.org")
        self.assertEqual(contact.host, "alpha.org")
        self.assertEqual(contact.missing, ("website", "year"))
        self.assertEqual(retired.missing, ("website", "year"))
        self.assertEqual(retired.evidence["known_facts"]["website_at"]["relation"], "retired-before-1998")
        url = next(verdict for verdict in annual if verdict.mention_id == "alpha-page-10")
        self.assertEqual(url.raw, "https://ALPHA.org/archive/1997")
        self.assertEqual(url.years, (1999,))

        reversed_document = copy.deepcopy(document)
        reversed_document["parts"].reverse()
        reversed_document["mentions"].reverse()
        reversed_result = list(read(parse_material(reversed_document)))
        self.assertEqual(fact_signatures(reversed_result), fact_signatures(original))

        changed_layout = copy.deepcopy(document)
        for index, part in enumerate(changed_layout["parts"]):
            part["locator"] = {"layout": "reflowed", "region": index, "old": part["locator"]}
        changed_result = list(read(parse_material(changed_layout)))
        self.assertEqual(fact_signatures(changed_result), fact_signatures(original))
        self.assertNotEqual(changed_result[0].location, original[0].location)

    @acceptance("D01", "D06", "S04")
    def test_issue_then_same_edition_bibliography_then_scan_only(self):
        mentions = [
            make_mention("alpha", "alpha.org", context_ids=()),
            make_mention("beta", "beta.org", context_ids=("postnote",)),
        ]
        postnote = {
            "id": "postnote",
            "at": {"page": 12},
            "years": [2000],
            "meaning": "explicit launch year for only the beta.org entry",
            "basis_ref": "postnote",
        }
        document = make_document(mentions, contexts=[postnote])
        without_issue = list(read(parse_material(document)))
        self.assertEqual(without_issue[0].kind, "candidate")
        self.assertEqual(without_issue[0].missing, ("year",))
        self.assertEqual(without_issue[1].years, (2000,))

        with_bibliography = copy.deepcopy(document)
        with_bibliography["contexts"].append(
            {
                "id": "bibliography",
                "at": {"edition": "1999-7"},
                "years": [1999],
                "meaning": "reliable same-edition bibliography publication year",
                "basis_ref": "catalogue record for the same edition",
            }
        )
        with_bibliography["mentions"][0]["context_ids"] = ["bibliography"]
        bibliography_result = list(read(parse_material(with_bibliography)))
        self.assertEqual(bibliography_result[0].kind, "annual")
        self.assertEqual(bibliography_result[0].years, (1999,))
        self.assertEqual(bibliography_result[1].years, (2000,))

        scan_only = copy.deepcopy(with_bibliography)
        scan_only["contexts"] = [
            postnote,
            {
                "id": "scan",
                "at": {"file": "scan.tif"},
                "years": [2025],
                "meaning": "scan action date only; not a website applicability date",
                "basis_ref": "scan log",
            },
        ]
        # The scan context exists in the material but is not an applicable
        # context for either website mention.
        scan_only["mentions"][0]["context_ids"] = []
        scan_result = list(read(parse_material(scan_only)))
        self.assertEqual(scan_result[0].kind, "candidate")
        self.assertEqual(scan_result[0].years, ())
        self.assertEqual(scan_result[0].missing, ("year",))
        self.assertEqual(scan_result[1].years, (2000,))

    @acceptance("D02", "D07", "D10", "E03")
    def test_evidence_binding_needs_no_parent_topic_or_template(self):
        mention = make_mention("alpha", "ALPHA.org")
        part = {
            "id": "alpha",
            "locator": {"line": 4001, "column": "网站"},
            "text": "ALPHA.org",
            "sha256": hashlib.sha256(b"ALPHA.org").hexdigest(),
        }
        document = make_document(
            [mention], parts=[part], metadata={"topic": "completely arbitrary"}
        )
        verdict = list(read(parse_material(document)))[0]
        self.assertEqual(verdict.kind, "annual")
        self.assertEqual(verdict.host, "alpha.org")
        self.assertEqual(verdict.raw, "ALPHA.org")
        self.assertEqual(verdict.location["locator"]["line"], 4001)
        self.assertEqual(verdict.location["website_at"], {"entry": "alpha"})
        self.assertEqual(verdict.evidence["source_version"], "v1")
        self.assertEqual(verdict.evidence["origin_url"], "https://original.invalid/item")
        self.assertEqual(verdict.evidence["extraction_method"], "test transcription")
        self.assertEqual(verdict.evidence["evidence_type"], "test_record")
        self.assertEqual(
            verdict.evidence["contexts"][0]["meaning"],
            "publication year applying to this website entry",
        )
        self.assertEqual(verdict.evidence["known_facts"]["website"], True)

        reused = copy.deepcopy(document)
        reused["material"]["version"] = "v2"
        reused["material"]["metadata"] = {"topic": "another topic"}
        reused_verdict = list(read(parse_material(reused)))[0]
        self.assertEqual(fact_signatures([reused_verdict]), fact_signatures([verdict]))
        self.assertEqual(reused_verdict.evidence["source_version"], "v2")
        self.assertEqual(reused_verdict.location, verdict.location)

    @acceptance("D04", "D09")
    def test_url_actual_host_email_domain_and_bare_name(self):
        mentions = [
            make_mention(
                "target",
                "https://ALPHA.org@Beta.org/deep/1997",
                form="url",
            ),
            make_mention(
                "mail",
                "Editor@Gamma.org",
                form="email",
                website=True,
            ),
            make_mention("bare", "DELTA.org"),
        ]
        result = {verdict.mention_id: verdict for verdict in read(parse_material(make_document(mentions)))}
        self.assertEqual(result["target"].host, "beta.org")
        self.assertEqual(result["target"].years, (1999,))
        self.assertNotIn("1997", str(result["target"].years))
        self.assertEqual(result["target"].raw, "https://ALPHA.org@Beta.org/deep/1997")
        self.assertEqual(result["mail"].host, "gamma.org")
        self.assertEqual(result["mail"].kind, "candidate")
        self.assertEqual(result["mail"].missing, ("website",))
        self.assertFalse(result["mail"].evidence["known_facts"]["website"])
        self.assertTrue(result["mail"].evidence["known_facts"]["declared_website"])
        self.assertEqual(result["bare"].host, "delta.org")
        self.assertEqual(result["bare"].raw, "DELTA.org")

    @acceptance("A04")
    def test_multiple_years_columns_and_email_dates_do_not_cross_multiply(self):
        contexts = [
            {"id": "two", "at": {"entry": "alpha"}, "years": [1998, 1999], "meaning": "two explicit years"},
            {"id": "left", "at": {"column": "left"}, "years": [1999], "meaning": "left column year"},
            {"id": "right", "at": {"column": "right"}, "years": [2000], "meaning": "right column year"},
            {"id": "mail-date", "at": {"mailbox": "inbox"}, "years": [1997], "meaning": "communication date only"},
        ]
        mentions = [
            make_mention("alpha", "alpha.org", context_ids=("two",)),
            make_mention("beta", "beta.org", context_ids=("left",)),
            make_mention("gamma", "gamma.org", context_ids=("right",)),
            make_mention("delta", "delta.org", context_ids=()),
            make_mention("mail", "editor@omega.org", form="email", website=False, context_ids=("mail-date",)),
        ]
        result = list(read(parse_material(make_document(mentions, contexts=contexts))))
        host_years = [
            (verdict.host, year)
            for verdict in result
            if verdict.kind == "annual"
            for year in verdict.years
        ]
        self.assertEqual(
            sorted(host_years),
            [("alpha.org", 1998), ("alpha.org", 1999), ("beta.org", 1999), ("gamma.org", 2000)],
        )
        self.assertNotIn(("beta.org", 2000), host_years)
        self.assertNotIn(("gamma.org", 1999), host_years)
        undated = next(verdict for verdict in result if verdict.mention_id == "delta")
        mail = next(verdict for verdict in result if verdict.mention_id == "mail")
        self.assertEqual(undated.kind, "candidate")
        self.assertEqual(undated.years, ())
        self.assertEqual(undated.missing, ("year",))
        self.assertEqual(mail.kind, "candidate")
        self.assertEqual(mail.years, ())
        self.assertEqual(mail.missing, ("website",))
        self.assertFalse(any(verdict.years == tuple(range(1996, 2002)) for verdict in result))

    @acceptance("E01")
    def test_documented_suffix_basis_ignores_suffix_dates_and_psl(self):
        basis = "historical registry record; registered 1900; retired 2100"
        mentions = [
            make_mention("history", "history.example", tld_basis=basis),
            make_mention("unknown", "unknown.example", tld_basis=None),
        ]
        document = make_document(mentions)
        result = {verdict.mention_id: verdict for verdict in read(parse_material(document))}
        self.assertEqual(result["history"].kind, "annual")
        self.assertEqual(result["history"].years, (1999,))
        self.assertEqual(result["unknown"].kind, "exclusion")
        self.assertEqual(result["unknown"].reason, "unknown_tld")

        changed_dates = copy.deepcopy(document)
        changed_dates["mentions"][0]["tld_basis"] = "historical registry record; registered 2030; retired 2031"
        changed = {verdict.mention_id: verdict for verdict in read(parse_material(changed_dates))}
        self.assertEqual(fact_signatures(changed.values()), fact_signatures(result.values()))

        documented = {verdict.mention_id: verdict for verdict in read(parse_material(document), documented_tlds={".example"})}
        self.assertEqual(documented["history"].kind, "annual")
        self.assertEqual(documented["unknown"].kind, "annual")
        self.assertTrue(documented["unknown"].normalization["tld_documented"])

    @acceptance("A04", "D13", "E03", "S03")
    def test_automatic_discovery_and_local_host_exclusions(self):
        text = (
            "https://ALPHA.org/a/1997, editor@beta.org gamma.net "
            "192.0.2.1 www.foo host.example.org.example.org unknown.zzz bad_label.org"
        )
        document = make_document([], parts=[{"id": "scan", "locator": {"line": 4001}, "text": text}])
        result = list(read(parse_material(document)))
        by_raw = {verdict.raw: verdict for verdict in result}
        self.assertEqual(len(result), 8)
        for raw, host in (
            ("https://ALPHA.org/a/1997", "alpha.org"),
            ("editor@beta.org", "beta.org"),
            ("gamma.net", "gamma.net"),
        ):
            self.assertEqual(by_raw[raw].kind, "candidate")
            self.assertEqual(by_raw[raw].scope, "active")
            self.assertEqual(by_raw[raw].host, host)
            self.assertEqual(by_raw[raw].missing, ("website", "year"))
            self.assertEqual(by_raw[raw].years, ())
        self.assertEqual(by_raw["192.0.2.1"].reason, "ip_address")
        self.assertEqual(by_raw["www.foo"].reason, "isolated_www_single_label")
        self.assertEqual(by_raw["host.example.org.example.org"].reason, "repeated_complete_tail")
        self.assertEqual(by_raw["unknown.zzz"].reason, "unknown_tld")
        self.assertEqual(by_raw["bad_label.org"].reason, "invalid_host_syntax")
        for verdict in result:
            self.assertEqual(verdict.kind, "candidate" if verdict.reason is None else "exclusion")
            self.assertEqual(verdict.location["locator"], {"line": 4001})
            self.assertEqual(
                text[verdict.location["start"] : verdict.location["end"]], verdict.raw
            )

    @acceptance("E03", "S03")
    def test_bad_offsets_raw_and_part_digest_only_exclude_dependents(self):
        mentions = [
            make_mention("good", "alpha.org", part="good"),
            make_mention("mismatch", "delta.org", part="mismatch"),
            make_mention("outside", "beta.org", part="outside", end=99),
            make_mention("digest", "gamma.org", part="digest"),
        ]
        parts = [
            {
                "id": "good",
                "locator": {"line": 1},
                "text": "alpha.org",
                "sha256": hashlib.sha256(b"alpha.org").hexdigest(),
            },
            {"id": "mismatch", "locator": {"line": 2}, "text": "omega.org"},
            {"id": "outside", "locator": {"line": 3}, "text": "beta.org"},
            {"id": "digest", "locator": {"line": 4}, "text": "gamma.org", "sha256": "0" * 64},
        ]
        document = make_document(mentions, parts=parts)
        result = {verdict.mention_id: verdict for verdict in read(parse_material(document))}
        self.assertEqual(result["good"].kind, "annual")
        self.assertEqual(result["mismatch"].kind, "exclusion")
        self.assertEqual(result["mismatch"].reason, "raw_location_mismatch")
        self.assertEqual(result["outside"].reason, "location_out_of_bounds")
        self.assertEqual(result["digest"].reason, "part_digest_mismatch")
        self.assertEqual(result["digest"].location["locator"], {"line": 4})

        bad_material_digest = copy.deepcopy(document)
        bad_material_digest["material"]["sha256"] = "f" * 64
        bad_material_digest["material"]["metadata"] = {"content_complete": True}
        with self.assertRaisesRegex(ValueError, "material content digest mismatch"):
            parse_material(bad_material_digest)

    @acceptance("D13")
    def test_candidate_channel_scopes(self):
        expected = {
            "ordinary": "active",
            "isc": "isc_raw",
            "common_crawl": "common_crawl_review",
        }
        for channel, scope in expected.items():
            with self.subTest(channel=channel):
                document = make_document(
                    [make_mention("candidate", "candidate.org", website=None, context_ids=())],
                    channel=channel,
                )
                verdict = list(read(parse_material(document)))[0]
                self.assertEqual(verdict.kind, "candidate")
                self.assertEqual(verdict.scope, scope)
                self.assertEqual(verdict.missing, ("website", "year"))

    @acceptance("D14")
    def test_discovery_traversals_do_not_grow_with_item_count(self):
        def traversal_count(text: str) -> tuple[int, int]:
            document = make_document(
                [], parts=[{"id": "scan", "locator": {"page": 1}, "text": text}]
            )
            with patch.object(reader_module, "_scan_part", wraps=reader_module._scan_part) as scan:
                result = list(read(parse_material(document)))
            return scan.call_count, len(result)

        single = traversal_count("alpha.org")
        hundred = traversal_count(" ".join(f"host{index}.org" for index in range(100)))
        self.assertEqual(single, (1, 1))
        self.assertEqual(hundred, (1, 100))

    @acceptance("D05", "D14")
    def test_partitions_shuffle_and_absolute_line_locators(self):
        hosts = ["alpha.org", "beta.org", "gamma.org"]
        whole = make_document(
            [],
            parts=[{"id": "whole", "locator": {"line": 4001}, "text": "\n".join(hosts)}],
        )
        split_parts = [
            {"id": f"line-{4001 + index}", "locator": {"line": 4001 + index}, "text": host}
            for index, host in enumerate(hosts)
        ]
        split = make_document([], parts=split_parts)
        shuffled = make_document([], parts=list(reversed(split_parts)))
        whole_result = list(read(parse_material(whole)))
        split_result = list(read(parse_material(split)))
        shuffled_result = list(read(parse_material(shuffled)))
        # Automatically assigned occurrence IDs include their physical part;
        # partitioning may change those IDs but never the recovered facts.
        discovery_facts = lambda verdicts: sorted(
            (v.raw, v.host, v.kind, v.years, v.scope, v.missing, v.reason)
            for v in verdicts
        )
        self.assertEqual(discovery_facts(split_result), discovery_facts(whole_result))
        self.assertEqual(discovery_facts(shuffled_result), discovery_facts(whole_result))
        self.assertEqual(
            [verdict.location["locator"]["line"] for verdict in shuffled_result],
            [4001, 4002, 4003],
        )

    @acceptance("D01", "D05")
    def test_late_issue_context_only_changes_dependent_verdict(self):
        mentions = [
            make_mention("alpha", "alpha.org", context_ids=()),
            make_mention("beta", "beta.org", context_ids=()),
        ]
        document = make_document(mentions)
        before = {verdict.mention_id: verdict for verdict in read(parse_material(document))}
        self.assertEqual(before["alpha"].kind, "candidate")
        self.assertEqual(before["beta"].kind, "candidate")

        updated = copy.deepcopy(document)
        updated["mentions"][0]["context_ids"] = ["issue"]
        after = {verdict.mention_id: verdict for verdict in read(parse_material(updated))}
        self.assertEqual(after["alpha"].kind, "annual")
        self.assertEqual(after["alpha"].years, (1999,))
        self.assertEqual(after["beta"], before["beta"])


if __name__ == "__main__":
    unittest.main()
