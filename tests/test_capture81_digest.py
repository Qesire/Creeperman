import sqlite3
import json
import unittest
from creeperman import source_capture_feed as feed


class TestDigest(unittest.TestCase):
    def setUp(self):
        q = self.q = sqlite3.connect(':memory:')
        self.addCleanup(q.close)
        q.executescript("""
            ATTACH ':memory:' AS evidence;
            CREATE TABLE source_reviews(seq INTEGER PRIMARY KEY,job TEXT UNIQUE,manifest TEXT,state TEXT);
            CREATE TABLE source_jobs(id TEXT PRIMARY KEY,task TEXT,manifest TEXT);
            CREATE TABLE evidence.screens(job TEXT,digest TEXT,report TEXT,state TEXT,next_at INTEGER);
        """ + feed.PROJECTION_DDL)
        for ddl in feed.REVIEW81_SCHEMA.values():
            q.execute(ddl)
        self.assertTrue(feed.ready81(q))
        for seq in [2,1]:
            job=str(seq)
            q.execute("INSERT INTO source_jobs VALUES(?,?,?)",(job,'{}','{"result":{"sha256":"d"}}'))
            q.execute("INSERT INTO source_reviews VALUES(?,?,?,'review_pending')",
                      (seq,job,'{"result":{"sha256":"r"},"policy_sha256":"p"}'))
            q.execute("INSERT INTO evidence.screens VALUES(?,'d',?,'screened',0)",
                      (job,json.dumps(dict(screen_revision='v',review_sha256='r',review_policy_sha256='p'))))
        q.commit()

    def check(self,job):
        q=self.q
        expected=feed._full81(q,100,'v',indexed=True)
        self.assertEqual(feed.compact81(q,100,'v'),expected)
        self.assertEqual(feed.parser(q,100,'v',indexed=True),expected)
        self.assertEqual(expected[0] if expected else None,job)

    def test_update_rollback_delete(self):
        self.check(None)
        self.assertFalse(self.q.in_transaction)
        self.q.execute("UPDATE source_reviews SET manifest='{}' WHERE seq=2")
        self.check('2')
        self.assertTrue(self.q.in_transaction)
        self.q.rollback()
        self.check(None)
        self.q.execute("DELETE FROM source_reviews WHERE seq=1")
        self.assertEqual(self.q.execute("SELECT count(*) FROM capture81_digest").fetchone()[0],1)
        self.check(None)

    def test_priority_and_due(self):
        self.q.execute("UPDATE evidence.screens SET state='retry',next_at=101")
        self.check(None)
        self.q.execute("UPDATE evidence.screens SET next_at=100")
        self.check('1')

    def test_policy_and_replacement(self):
        self.q.execute("UPDATE source_reviews SET manifest=json_set(manifest,'$.policy_sha256','other') WHERE seq=2")
        self.check('2')
        self.q.execute("INSERT OR REPLACE INTO source_reviews VALUES(1,'1','{}','review_pending')")
        self.check('1')

    def test_partial_fallback(self):
        self.q.execute("DELETE FROM capture81_digest")
        self.q.execute("DELETE FROM evidence.screens")
        self.assertEqual(feed.parser(self.q,100,'v',indexed=True)[0],'1')
        self.q.execute("DROP TRIGGER capture81_digest_insert")
        self.assertFalse(feed.ready81(self.q))
        self.assertEqual(feed.parser(self.q,100,'v',indexed=True)[0],'1')

    def test_invalid_input_does_not_add_digest(self):
        self.q.execute("UPDATE source_reviews SET manifest='not_json' WHERE seq=2")
        self.assertIsNone(self.q.execute("SELECT 1 FROM capture81_digest WHERE seq=2").fetchone())

    def test_revision_and_new_parser(self):
        self.q.execute("UPDATE source_jobs SET manifest=? WHERE id='2'",('{"result":{"sha256":"e"}}',))
        self.check('2')
        self.q.execute("UPDATE evidence.screens SET report='{}' WHERE job='1'")
        self.check('1')
