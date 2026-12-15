"""Regression tests for ordered, incremental reads of a frozen SourceLedger."""
import hashlib
import json
import sqlite3
import unittest
import zlib

from creeperman.recall_checkpoint import checkpoint


def packed(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")


def stated(edition, hostname, year=1999, **extra):
    return dict(edition=edition, year=year, hostname=hostname, **extra)


class CheckpointTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.executescript("""
            CREATE TABLE issues(
                id TEXT PRIMARY KEY, meta BLOB NOT NULL, n INTEGER NOT NULL, sha TEXT NOT NULL,
                size INTEGER NOT NULL, finished INTEGER NOT NULL, freed INTEGER DEFAULT 0
            );
            CREATE TABLE observations(
                id TEXT, seq INTEGER, data BLOB NOT NULL, PRIMARY KEY(id,seq)
            ) WITHOUT ROWID;
        """)

    def issue(self, name, rows, *, freed=1, seqs=None):
        blobs = [zlib.compress(packed(row), 1) for row in rows]
        digest = hashlib.sha256(b"".join(blobs)).hexdigest()
        metadata = packed(dict(edition=name, year=rows[0]["year"] if rows else 1999))
        if seqs is None:
            seqs = range(len(rows))
        # Physical insert order differs from source order. Only seq determines
        # the byte stream for the digest and the first occurrence of a key.
        entries = [(name, seq, blob) for seq, blob in zip(seqs, blobs, strict=True)]
        with self.db:
            cursor = self.db.execute(
                "INSERT INTO issues VALUES(?,?,?,?,?,?,?)",
                (name, metadata, len(rows), digest, 4096, 1234, freed),
            )
            self.db.executemany("INSERT INTO observations VALUES(?,?,?)", reversed(entries))
        return cursor.lastrowid

    def test_late_volume_and_independent_later_recovery(self):
        from creeperman.recall_editions import LATE_VOLUMES
        edition, (_, digest) = next(iter(LATE_VOLUMES.items()))
        row = stated(edition, 'library.example.org', year=2000, sha256=digest)
        first = self.issue(edition, [row])
        self.assertEqual(checkpoint(self.db,set()),(first,[]))
        other = stated('independent', 'library.example.org', year=2000, support_only=True)
        end = self.issue('independent',[other])
        for start in (0,first):
            _, delta = checkpoint(self.db,set(),start)
            self.assertEqual(delta[0]['edition'],'independent')
            self.assertNotIn('support_only',delta[0])
            self.assertTrue(delta[0]['recovered_after_date_check'])
        self.assertEqual(checkpoint(self.db,{(2000, 'library.example.org')}),(end,[]))

    def test_commit_order_first_occurrence_and_original_fields(self):
        known = {(1999, "known.example.org")}
        before = known.copy()
        first = stated("z-first", "www.example.org", raw_token="HTTP://WWW.Example.ORG",
                       locator="原刊.txt:byte:31", flags=["ocr_unverified"], extra={"page": 7})
        bare = stated("z-first", "example.org")
        self.issue("z-first", [
            stated("z-first", "known.example.org"), first, bare,
            stated("z-first", "www.example.org", locator="later"),
        ], freed=0)
        self.issue("a-second", [stated("a-second", "www.example.org", locator="other issue")])
        next_year = stated("y-third", "www.example.org", year=2000)
        other_year = stated("y-third", "known.example.org", year=2000)
        self.issue("y-third", [next_year, other_year])
        end = self.issue("empty", [], freed=0)
        self.assertEqual(checkpoint(self.db, known), (end, [first, bare, next_year, other_year]))
        self.assertEqual(known, before)
        self.assertEqual(checkpoint(self.db, known, start=end), (end, []))

    def test_empty_and_incremental_runs_cross_zero_and_known_only_issues(self):
        self.assertEqual(checkpoint(self.db, set()), (0, []))
        previous = self.issue("empty", [])
        self.assertEqual(checkpoint(self.db, set()), (previous, []))
        old = stated("early", "first.example.org")
        cursor = self.issue("early", [old])
        self.assertEqual(checkpoint(self.db, set(), previous), (cursor, [old]))
        known = {(1999, old["hostname"])}
        known_end = self.issue("already", [stated("already", old["hostname"])])
        self.assertEqual(checkpoint(self.db, known, cursor), (known_end, []))
        new = stated("later", "new.example.org")
        last = self.issue("later", [new], freed=0)
        self.assertEqual(checkpoint(self.db, known, start=known_end), (last, [new]))
        self.assertEqual(known, {(1999, old["hostname"])})

    def test_cursor_is_rowid_even_with_gaps(self):
        first = self.issue("first", [])
        self.issue("gap", [])
        row = stated("last", "last.example.org")
        last = self.issue("last", [row])
        with self.db:
            self.db.execute("DELETE FROM issues WHERE id='gap'")
        self.assertEqual(checkpoint(self.db, set(), start=first), (last, [row]))

    def test_invalid_cursor_on_empty_and_populated_ledger(self):
        for start in (-1, 1):
            with self.subTest(start=start), self.assertRaises(ValueError):
                checkpoint(self.db, set(), start=start)
        last = self.issue("issue", [])
        for start in (-1, last + 1):
            with self.subTest(start=start), self.assertRaises(ValueError):
                checkpoint(self.db, set(), start=start)

    def test_damaged_digest_cannot_be_skipped_even_for_known_keys(self):
        known = {(1999, "known.example.org")}
        self.issue("valid", [stated("valid", "fresh.example.org")])
        self.issue("bad", [stated("bad", "known.example.org")])
        with self.db:
            self.db.execute("UPDATE issues SET sha=? WHERE id='bad'", ("0" * 64,))
        with self.assertRaises(ValueError):
            checkpoint(self.db, known)
        self.assertEqual(known, {(1999, "known.example.org")})

    def test_count_must_equal_observations_even_if_hash_matches(self):
        self.issue("one", [stated("one", "one.example.org")])
        for count in (0, 2):
            with self.db:
                self.db.execute("UPDATE issues SET n=?", (count,))
            with self.subTest(count=count), self.assertRaises(ValueError):
                checkpoint(self.db, set())

    def test_sequence_gaps_and_nonzero_first_sequence_with_valid_digest(self):
        rows = [stated("broken", "a.example.org"), stated("broken", "b.example.org")]
        for seqs in ((0, 2), (1, 2)):
            with self.db:
                self.db.execute("DELETE FROM observations")
                self.db.execute("DELETE FROM issues")
            self.issue("broken", rows, seqs=seqs)
            with self.subTest(seqs=seqs), self.assertRaises(ValueError):
                checkpoint(self.db, set())

    def test_edition_must_match_parent_despite_valid_digest(self):
        self.issue("actual", [stated("elsewhere", "x.example.org")])
        with self.assertRaises(ValueError):
            checkpoint(self.db, set())

