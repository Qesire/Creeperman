"""Exercise temporary edition reservations with actual projections, approvals and receipts."""
import pytest

pytest.importorskip("zstandard")
from test_d140_local import current
from test_d140_printed_sites import EXPECTED, SITES, _context, _packet
from creeperman.d140 import annual_queue, edition_awards, printed_sites, probe
from creeperman.d140.common import database, decode, fingerprint, save, sha


@pytest.mark.parametrize("overlap", [2, len(EXPECTED)])
def test_held_foreign_request_releases_only_its_uncredited_keys(tmp_path, overlap):
    settings, inbox, item, _, _ = _packet(tmp_path, SITES)
    frozen = sha(inbox.root / "authority/frozen.json")
    queue = annual_queue.Queue(inbox.root, tmp_path / "followup.sqlite")
    journal, approved = tmp_path / "flow.sqlite", tmp_path / "edition-approved"
    with _context(settings, inbox) as ctx:
        assert not queue.project(probe.Frozen(ctx.index, ctx.binding["id"], ctx.data_kind))["blocked"]
        plan = printed_sites.compile_plan(item, ctx, frozen, set())
    # A well-formed approval from a different batch whose receipt is unavailable.
    # Only the writer may put it on hold, after trying to reopen that packet.
    other = dict(plan, batch="a" * 64, entries=plan["entries"][:overlap])
    foreign = approved / (fingerprint(other) + ".json")
    save(foreign, other)
    occupied = {e["selector"]["hostname"] for e in other["entries"]}

    def run():
        with _context(settings, inbox) as ctx:
            return printed_sites.submit(inbox, ctx, frozen, queue.path, journal, approved, limit=3, seconds=10)

    def drain():
        return edition_awards.drain(inbox, settings, approved, fence=lambda: None, limit=3)

    first = run()
    assert first["checked"] == 1 and not first["errors"]
    assert first["entries"] == len(EXPECTED) - overlap and first["approvals"] == int(overlap < len(EXPECTED))
    with database(journal) as db:
        row, = db.execute("SELECT status,next,approval,pending FROM printed")
        assert row["status"] == "awaiting_approval" and not row["next"] and row["pending"] is None
        assert bool(row["approval"]) == bool(first["approvals"])
    pending = set(edition_awards._pending(inbox, approved))
    assert len(pending) == 1 + first["approvals"]
    again = run()
    assert not again["approvals"] and not again["errors"]
    if first["approvals"]:
        assert not again["checked"]  # no duplicate submission while our own approval is pending
    assert set(edition_awards._pending(inbox, approved)) == pending and not current(inbox.root)
    result = drain()
    assert result["held_editions"] == 1 and result["held_edition"] == foreign.stem
    assert result["net"] == len(EXPECTED) - overlap
    assert set(current(inbox.root)) == {(h, 1999) for h in EXPECTED - occupied}

    released = run()
    assert released["entries"] == overlap and released["approvals"] == 1 and not released["errors"]
    request, = edition_awards._pending(inbox, approved)
    resumed = decode(request.read_bytes())
    assert resumed["batch"] == item["job"] and resumed["version"] == item["version"]
    assert {e["selector"]["hostname"] for e in resumed["entries"]} == occupied
    assert run()["checked"] == 0 and drain()["net"] == overlap
    assert set(current(inbox.root)) == {(h, 1999) for h in EXPECTED}
    assert not run()["checked"] and drain() is None
