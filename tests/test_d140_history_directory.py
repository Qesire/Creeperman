"""Guard the common no-match path on queues with a lease completion index."""
import sqlite3
from contextlib import closing

from creeperman.d140 import history, native


def test_no_history_hit_does_not_walk_unrelated_leases():
    with closing(sqlite3.connect(":memory:")) as db:
        db.executescript("""
          CREATE TABLE source_jobs(id TEXT PRIMARY KEY, task TEXT, token TEXT,
                                   state TEXT, manifest TEXT, result_sha TEXT);
          CREATE TABLE source_leases(token TEXT PRIMARY KEY, job TEXT, status TEXT, ended REAL);
          CREATE INDEX source_leases_completed ON source_leases(status, ended);
          CREATE INDEX source_jobs_content ON source_jobs(
            json_extract(task,'$.source_url'),json_extract(task,'$.format'),
            coalesce(json_extract(task,'$.input.sha256'),json_extract(manifest,'$.input.sha256')));
        """)
        db.executemany("INSERT INTO source_leases VALUES(?,?,'committed',?)",
                       [(str(i), str(i), i) for i in range(3000)])
        db.execute("""INSERT INTO source_jobs SELECT job, json_object('source_url','https://old.example/'||job,
                      'format','html'), token,'parsed','{}',NULL FROM source_leases""")
        task = dict(evidence_schema=native.SCHEMA, action="consume", format="html",
                    source_url="https://new.example/index.html")
        # A single pass over unrelated leases exceeds this instruction count.
        for pin in (None, "a"*64):
            db.set_progress_handler(lambda: 1, 2000)
            assert history.prior_scope(db, dict(task, input={"sha256": pin})) is None
            db.set_progress_handler(None, 0)
