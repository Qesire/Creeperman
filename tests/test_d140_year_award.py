"""Use the real authority and serializer with a synthetic, independently replayed annual query."""
import pytest

from creeperman import cdx
from creeperman.d140 import annual_awards as awards, annual_service, checkpoint
from creeperman.d140.common import database, decode
from test_d140_local import current
from test_d140_year_http import witness, fake, observation
from test_d140_year_queue import planned


def test_one_replayed_capture_only_one_award_even_after_lost_queue_ack(tmp_path, monkeypatch):
    cfg, box, q, _ = planned(tmp_path)
    window, target, _ = witness(q)
    key = target["hostname"], target["year"]
    assert key not in current(box.root)
    def run():
        return awards.settle(box, cfg, q, window.path, limit=4)
    with monkeypatch.context() as m:
        publish = awards.Coordinator.publish_reviewed
        def crash(self, *a, **k):
            publish(self, *a, **k)
            raise OSError("power cut")
        m.setattr(awards.Coordinator, "publish_reviewed", crash)
        with pytest.raises(OSError):
            run()
    assert key in current(box.root)
    resumed = run()
    assert resumed["net"] == 0 and run() is None
    assert set(current(box.root)) == {key}
    with database(q.path) as db:
        receipt = decode(db.execute("SELECT receipt FROM resolutions").fetchone()[0])
        assert receipt["new_count"] == 1 and receipt["idempotent"]
    extras = {"network/followup.sqlite": q.path, "network/annual.sqlite": window.path}
    ref = checkpoint.capture(box.root, tmp_path/"cold", cfg["source_review"], extra=extras)
    out = tmp_path/"restore"
    checkpoint.restore(tmp_path/"cold", ref["sha256"], out)
    assert set(current(out)) == {key}
    assert all((out/k).exists() for k in extras)


def test_unattested_capture_retained_without_credit(tmp_path):
    cfg, box, q, _ = planned(tmp_path)
    target = q.ready(1)[0]
    item = observation(target, "-")
    item[4] = "-"
    window, _ = fake(q, [1, [cdx.FIELDS, item]])
    assert annual_service.run_one(q, window, target, q.current(target)) == "witness"
    assert awards.settle(box, cfg, q, window.path, limit=1)["net"] == 0
    assert not current(box.root) and q.summary()["states"]["manual"] == 1


@pytest.mark.parametrize("status,mime", [("302","-"),("206","application/pdf"),("404","image/png"),
                                          ("200","text/plain; charset=UTF-8")])
def test_bound_historical_response_has_no_html_or_200_gate(tmp_path, status, mime):
    cfg, box, q, _ = planned(tmp_path)
    target = q.ready(1)[0]
    item = observation(target, status, mime)
    item[4] = "-"  # Payload digest is not the archived API response SHA-256.
    invalid = observation(target, "-")
    invalid[4] = "-"
    window, _ = fake(q, [1, [cdx.FIELDS, invalid, item]])
    assert annual_service.run_one(q, window, target, q.current(target)) == "witness"
    assert awards.settle(box, cfg, q, window.path, limit=1)["net"] == 1
    assert (target["hostname"], target["year"]) in current(box.root)


def test_changed_raw_evidence_cannot_award(tmp_path):
    cfg, box, q, _ = planned(tmp_path)
    window, target, _ = witness(q)
    with database(window.path, write=True) as db:
        db.execute("UPDATE annual_attempt SET body=? WHERE id=1", (b"0",))
    with pytest.raises(ValueError):
        awards.settle(box, cfg, q, window.path, limit=1)
    assert not current(box.root) and q.summary()["states"]["witness"] == 1
