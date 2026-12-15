"""Local fixtures only. Never open a real authority or a cloud database."""
from contextlib import closing
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory

import pytest

from creeperman.core import bit
from creeperman.recall_local_stage import RULES, ingest, next_seq


D = "d" * 64
H = "www.alpha.example.org"


def row(i, y=1998, h=H, **fields):
    r = dict(hostname=h, year=y, field_date="1998-05-17", source_family="periodical_ocr_web",
             source_url="https://example.org/a", locator="file:71", sha256="1" * 64)
    r.update(fields)
    return i, y if y in range(1996, 2002) else 0, h, json.dumps(r).encode()


def lookup(year, name):
    return bit(1996), bit(1997), "0.7100"


def feed(db, n, rows, digest=D, assess=lookup, binding="B-A-W"):
    return ingest(db, (digest, n), rows, assess_host=assess, binding=binding)


@pytest.fixture
def db():
    with closing(sqlite3.connect(":memory:")) as conn:
        yield conn


def test_reopen_after_partial_page_and_overlap():
    with TemporaryDirectory() as tmp:
        path = Path(tmp) / "stage.sqlite"
        with closing(sqlite3.connect(path)) as db:
            assert next_seq(db, D) == 1
            status = feed(db, 3, [row(1)])
            assert status["next_seq"] == 2 and not status["complete"]
        with closing(sqlite3.connect(path, isolation_level=None)) as db:
            assert next_seq(db, D) == 2
            status = feed(db, 3, [row(1), row(2), row(3)], assess=lambda *_: pytest.fail())
            assert status["complete"] and status["next_seq"] == next_seq(db, D) == 4
            assert status["counts"]["replayed"] == 1
            assert status["counts"]["inserted"] == 2
            assert status["counts"]["new_keys"] == 0
            assert feed(db, 3, [row(1), row(2), row(3)])["counts"]["replayed"] == 3
            assert db.execute("SELECT binding,rules FROM local_meta").fetchone() == ("B-A-W", RULES)
            assert db.execute("""SELECT payload,date,source_url,locator,sha256,action
                                 FROM local_sightings WHERE seq=1""").fetchone() == (
                row(1)[3], "1998-05-17", "https://example.org/a", "file:71", "1" * 64, "ocr_mention")


def test_exact_year_host_membership_and_cross_source_support(db):
    c = feed(db, 4, [row(1, 1996), row(2, 1997), row(3), row(4, h="alpha.example.org")])["counts"]
    assert (c["baseline"], c["reviewed"], c["unseen"], c["new_keys"]) == (1, 1, 2, 4)
    extra = feed(db, 3, [row(1), row(2, locator="file:1"),
                         row(3, source_url="https://example.net/b", sha256="2"*64)], digest="b"*64)
    assert extra["counts"]["new_keys"] == 0
    assert db.execute("SELECT observations,source_urls,artifacts FROM local_support WHERE y=1998 AND h=?",
                      (H,)).fetchone() == (4, 2, 2)
    assert db.execute("SELECT count(*),min(weight) FROM local_keys").fetchone() == (4, "0.7100")


def test_missing_dates_weights_and_bad_names_retained(db):
    def weight(y, h):
        return 0, 0, None if y == 1998 else "0"
    rows = [row(1, None), row(2, 2007), row(3, h="", hostname="bad!name"),
            row(4), row(5, 2001), row(6, flags=[{}])]
    c = feed(db, 6, rows, assess=weight)["counts"]
    assert (c["inserted"], c["undated"], c["quarantined"], c["no_weight"]) == (6, 2, 2, 1)
    assert db.execute("SELECT y,weight FROM local_keys ORDER BY y").fetchall() == [(1998, None), (2001, "0")]
    assert [r[0] for r in db.execute("SELECT payload FROM local_sightings ORDER BY seq")] == [r[3] for r in rows]


def test_quarantined_valid_keys_still_receive_masks_and_weight(db):
    rows = [row(1, 1996, "www.com"), row(2, 1997, "a.org.org"),
            row(3, 1998, "a.xtl"), row(4, 1998, "a.xtl"), row(5, None, "www.com")]
    c = feed(db, 5, rows)["counts"]
    assert (c["quarantined"], c["new_keys"], c["undated"]) == (5, 3, 1)
    assert db.execute("SELECT DISTINCT action FROM local_sightings").fetchall() == [("hostname_quarantine",)]
    assert db.execute("""SELECT y,h,baseline_mask,reviewed_mask,weight,membership
                         FROM local_keys ORDER BY y""").fetchall() == [
        (1996, "www.com", 1, 2, "0.7100", "baseline"),
        (1997, "a.org.org", 1, 2, "0.7100", "reviewed"),
        (1998, "a.xtl", 1, 2, "0.7100", "unseen"),
    ]


def test_transaction_rollback_during_lookup_or_stream(db):
    feed(db, 3, [row(1)])
    def interrupted():
        yield row(2, 1999)
        raise OSError("input lost")
    with pytest.raises(OSError):
        feed(db, 3, interrupted())
    with pytest.raises(ValueError, match="weight"):
        feed(db, 3, [row(2), row(3, 1997)], assess=lambda *_: (0, 0, "NaN"))
    assert not db.in_transaction and next_seq(db, D) == 2
    assert db.execute("SELECT count(*) FROM local_keys").fetchone() == (1,)
    assert db.execute("SELECT count(*) FROM local_sightings").fetchone() == (1,)
    assert feed(db, 3, [row(2), row(3, 1997)])["complete"]


def test_replay_conflicts_binding_and_cursor_guards(db):
    feed(db, 4, [row(1)])
    for bad in ([row(0)], [row(3)], [row(2), row(4)], [row(2), row(2)],
                [row(1, locator="replaced")], [row(2, hostname="different.com")]):
        with pytest.raises(ValueError):
            feed(db, 4, bad)
    with pytest.raises(ValueError, match="binding"):
        feed(db, 4, [row(2)], binding="changed")
    with pytest.raises(ValueError, match="size"):
        feed(db, 5, [row(2)])
    assert next_seq(db, D) == 2
    assert feed(db, 0, [], digest="a"*64)["complete"]


def test_page_bound_consumes_only_one_extra_row_for_error(db):
    def pages():
        for n in range(1, 130):
            yield row(n)
        pytest.fail("unbounded iteration")
    with pytest.raises(ValueError, match="128"):
        feed(db, 129, pages())
    assert next_seq(db, D) == 1
    assert feed(db, 129, (row(n) for n in range(1, 129)))["next_seq"] == 129
    assert feed(db, 129, [row(129)])["complete"]
