from types import SimpleNamespace

import pytest

pytest.importorskip("zstandard")

from creeperman.d140 import cli, directory_feed as feed, directory_forecast, directory_growth as growth
from creeperman.d140.common import save
from test_d140_directory_feed import setup
from test_d140_directory_growth_feed import profile, config, BASE
from test_d140_directory_forecast import hot


def test_single_vote_per_host_and_explicit_scope_before_verification(tmp_path):
    hub, worker, _ = setup(tmp_path)
    worker.close()
    path = tmp_path/"profile.json"
    first, lead = "https://other.example.org/news/", "https://www.other.example.org/links/"
    data = profile(path, first, BASE, lead, "https://www.ibiblio.org/archive/", "https://www.delorie.com/archives/")
    witness = data["leads"][2]["witness"]
    witness.update(label="Directory of web sites", signal=growth.signal(lead, "Directory of web sites"))
    assert witness["signal"] == "web-directory"
    opts = dict(role="frontier", data_kind="recorded", frontier=dict(providers=hub.providers),
                directory_feed=dict(growth=config(path)))
    plan = growth.prospects(data, opts)
    assert plan["counts"] == {"authorized": 1, "outside_scope": 1, "unregistered": 2}
    assert plan["groups"][0]["representative"] == "www.delorie.com"
    assert plan["groups"][1]["urls"] == [lead, first]
    assert plan["groups"][1]["parents"] == ["curator"]
    assert growth.profile(path, hub, ["education"])[2].keys() == {"learned-"+growth.fingerprint(BASE)}


def test_fresh_high_potential_links_are_validated_before_a_generic_archive(tmp_path):
    hub, _ = hot(tmp_path)
    path = tmp_path/"profile.json"
    names = ["adminet", "ariadne", "lwn"]
    urls = ["https://"+hub.providers[name]["hosts"][0]+"/archive/" for name in names]
    urls[2] = "https://"+hub.providers["lwn"]["hosts"][0]+"/sites/"
    data = profile(path, *urls)
    text = "Selected Internet Resources"
    data["leads"][2]["witness"].update(label=text, signal=growth.signal(urls[2], text))
    save(path, data, replace=True)
    owner = feed.Feed(hub, tmp_path/"idx", providers={}, growth=config(path, *names), acquire=True)
    forecast = directory_forecast.select(owner)
    assert forecast["activated"] == ["lwn", "adminet"]
    assert forecast["registered_services"] == len(hub.discovery["providers"])
    assert forecast["routed_services"] == 3 and forecast["funded_services"] == []
    assert forecast["viable"] == forecast["stocked_services"] == 0


def test_profile_publication_wakes_exhaustion_sleep(tmp_path, monkeypatch):
    hub, worker, _ = setup(tmp_path)
    worker.close()
    path = tmp_path/"profile.json"
    profile(path)
    owner = feed.Feed(hub, tmp_path/"idx", providers={}, growth=config(path), acquire=True)
    assert not owner.profile_changed()
    assert owner.tick(None)["forecast"]["routed_services"] == 0
    args = SimpleNamespace(command="directory-feed", continuous=True, stop_file=tmp_path/"stop", pause_file=None)
    clock, calls = [0.0], []

    def poll():
        calls.append(clock[0])
        if len(calls) == 2:
            args.stop_file.touch()
        return dict(state="exhausted")

    def wait(seconds):
        clock[0] += seconds
        if clock[0] == 1:
            profile(path, BASE)

    monkeypatch.setattr(cli.time, "sleep", wait)
    monkeypatch.setattr(cli.time, "monotonic", lambda: clock[0])
    cli._run(poll, args, changed=owner.profile_changed)
    assert calls == [0, 1]
    assert owner.profile_changed()
    owner._refresh()
    assert not owner.profile_changed() and len(owner.indexes) == 1
