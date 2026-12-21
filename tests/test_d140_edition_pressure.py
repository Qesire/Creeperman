import sqlite3
from types import SimpleNamespace

import pytest

from creeperman.d140 import edition_rollout as r


def test_rolled_back_page_is_revalidated_in_full(monkeypatch):
    seen, naps = [], []

    def handoff(f, **kw):
        seen.append([kw["after"], kw["limit"]])
        if len(seen) == 2:
            exc = sqlite3.OperationalError()
            exc.sqlite_errorcode = sqlite3.SQLITE_BUSY
            raise exc
        return dict(eligible=1, replaced=1, next_after=84 if len(seen) == 1 else None,
                    version=r.native.version("periodical"), skipped_retained=0,
                    paid_bytes=300, paid_requests=2, previously_blocked=1)

    monkeypatch.setattr(r.edition_upgrade, "migrate_v2", handoff)
    monkeypatch.setattr(r, "sleep", naps.append)
    v = r.rollout(SimpleNamespace(lease_seconds=12), apply=True, limit=16)
    assert seen == [[0, 16], [84, 16], [84, 8]] and naps
    assert v["counts"]["busy"] == 1 and v["counts"]["replaced"] == 2
    assert v["counts"]["paid_bytes"] == 600


def test_irrecoverable_ledger_error_propagates(monkeypatch):
    def bad(*a, **kw):
        exc = sqlite3.OperationalError("full")
        exc.sqlite_errorcode = sqlite3.SQLITE_FULL
        raise exc
    monkeypatch.setattr(r.edition_upgrade, "migrate_v2", bad)
    with pytest.raises(sqlite3.OperationalError, match="full"):
        r.rollout(None, apply=True)
