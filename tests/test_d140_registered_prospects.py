"""A live review queue follows committed approvals, independently of new receipts."""
from pathlib import Path
from types import SimpleNamespace

import pytest

pytest.importorskip("zstandard")

from creeperman.d140 import cli, directory_growth as growth
from creeperman.d140.common import database, decode, fingerprint, save, wire


def _setup(root, *, legacy=False):
    sample = Path(__file__).resolve().parents[1]/"docs/operations/D140_CONTINUOUS_CONFIG_20261227.json"
    config = decode(sample.read_bytes())
    cfg, registry = root/"node.json", root/"services.json"
    config["directory_feed"]["growth"] = dict(profile="profile.json", providers=["education"])
    save(registry, dict(schema="d140.directory-registry.v1", services={}))
    if not legacy:
        config["frontier"]["directory_registry"] = registry.name
    save(cfg, config)
    hub = cli.Node(cfg).frontier()
    entry = dict(policy=dict(hub.providers["education"], hosts=["press.example.org", "www.press.example.org"]),
                 grant=hub.discovery["providers"]["education"], parallel=True)
    with database(root/"growth.sqlite", write=True, schema=growth.DDL) as db:
        db.execute("""INSERT INTO debits VALUES(
            'source','record','education',1,1,500,1,1,0,NULL,'original')""")
        for host in ("press.example.org", "www.press.example.org", "elsewhere.example.org"):
            url = f"https://{host}/news/"
            db.execute("INSERT INTO citations VALUES(?,?,?,?,?)",
                       (url, "education", "https://www.educationworld.com/", "source",
                        wire(dict(url=url, signal="archive"))))
    args = ["--frontier", str(hub.path), "--state", str(root), "--evidence", str(root/"incoming"),
            "--prospects-config", str(cfg)]
    return hub, registry, dict(schema="d140.directory-registry.v1", services={"press": entry}), args


def test_only_committed_services_refresh_the_review_queue_during_idle_follow(tmp_path, monkeypatch):
    hub, registry, proposed, args = _setup(tmp_path)
    written, observed = [], []
    stop = tmp_path/"stop"

    def publish(path, data, **kwargs):
        written.append(path.name)
        save(path, data, **kwargs)

    def pulse(_):
        review = decode((tmp_path/"prospects.json").read_bytes())
        observed.append(review["counts"])
        if len(observed) == 1:
            save(registry, proposed, replace=True)
        elif len(observed) == 2:
            hub.directory_registry.refresh(hub)
            registry.write_text("{")  # an uncommitted edit has no authority
        else:
            stop.touch()

    monkeypatch.setattr(growth, "save", publish)
    monkeypatch.setattr(growth, "time", SimpleNamespace(sleep=pulse))
    growth.main([*args, "--follow", "--stop-file", str(stop)])
    assert observed == [{"unregistered": 2}, {"unregistered": 2}, {"authorized": 1, "unregistered": 1}]
    assert written == ["profile.json", "prospects.json", "prospects.json"]
    review = decode((tmp_path/"prospects.json").read_bytes())
    assert review["profile_sha256"] == fingerprint(decode((tmp_path/"profile.json").read_bytes()))
    group, = [g for g in review["groups"] if g["provider"] == "press"]
    assert len(group["urls"]) == 2
    with database(hub.path) as db:
        assert not db.execute("SELECT 1 FROM discovery_attempts").fetchone()
        assert not db.execute("SELECT 1 FROM attempts").fetchone()


def test_pre_registry_frontier_stays_read_only_even_with_a_newer_review_config(tmp_path):
    hub, registry, proposed, args = _setup(tmp_path, legacy=True)
    cfg = Path(args[-1])
    config = decode(cfg.read_bytes())
    config["frontier"]["directory_registry"] = registry.name
    save(cfg, config, replace=True)
    save(registry, proposed, replace=True)
    growth.main(args)
    assert decode((tmp_path/"prospects.json").read_bytes())["counts"] == {"unregistered": 2}
    with database(hub.path) as db:
        assert not db.execute("SELECT 1 FROM sqlite_schema WHERE name='directory_services'").fetchone()


def test_review_config_cannot_borrow_other_registry_approvals(tmp_path):
    hub, registry, proposed, args = _setup(tmp_path)
    save(registry, proposed, replace=True)
    hub.directory_registry.refresh(hub)
    cfg = Path(args[-1])
    config = decode(cfg.read_bytes())
    config["frontier"]["directory_registry"] = "elsewhere.json"
    save(cfg, config, replace=True)
    with pytest.raises(ValueError, match="mismatched directory registry"):
        growth.main(args)
    assert not (tmp_path/"prospects.json").exists()
