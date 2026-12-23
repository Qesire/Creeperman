"""End-to-end synthetic directory control. No authorization or network outside tmp_path."""
from contextlib import closing
from copy import deepcopy

import pytest

pytest.importorskip("zstandard")
from d140_document_support import Documents, ia_metadata, ref
from d140_periodical_support import witness
from test_d140_local import current, start
from test_d140_periodical_lists import FIELD

from creeperman.d140 import edition_awards, issue_growth_review as review, local
from creeperman.d140.common import decode, fingerprint, save, sha, wire
from creeperman.source_settlement import Coordinator


def _packet(tmp_path, occurrences=1, cross_year=False, second_column=False, year=1999, started=None):
    if started is None:
        _, settings, inbox = start(tmp_path, cold=False, records=256)
    else:
        settings, inbox = started
    settings["pool_policies"] = True
    existing = set(current(inbox.root))
    fleet = Documents(tmp_path / "fixture", limits=inbox.limits)
    item = "powerplaymagazine-fixture" if year == 1999 else f"powerplaymagazine-fixture-{year}"
    title = (f"Power Play Magazine {year}/{year + 1}" if cross_year
             else f"Power Play Magazine June {year}")
    review_entry = FIELD.partition("\n\n")[2]
    second = FIELD.replace("Acme", "Beta").replace("http://www.acme.com/", "http://www.beta.com/")
    body = (((f"Power Play {year}/{year + 1}\n" if cross_year else "") + FIELD
             + ("\n" + review_entry) * (occurrences - 1) + ("\n" + second if second_column else "")
             + "\nLetters\nhttp://other.com/\n").encode() + b" " * 2200)
    task = witness(fleet.root, item, title=title, collection=["powerplaymagazine"],
                   date=f"{year}-06-01", year=year)
    meta = decode(ia_metadata(item, title, body, date=f"{year}-06-01"))
    meta["metadata"]["collection"] = ["powerplaymagazine"]
    md = wire(meta)
    fleet.submit(task)
    result = fleet.collect(md, body)
    assert result["state"] == "complete"
    assert result["cost"]["requests"] == 3 and result["cost"]["bytes"] == len(md) + len(body)
    settings["source_review"]["rules"][0]["input_sha256"] = ref(body)["sha256"]
    inbox.pull(fleet.central, {"w": fleet.box})
    batch, = local.consume(inbox, settings, processes=1)["batches"]
    assert set(current(inbox.root)) == existing
    packet = edition_awards.packet(inbox, batch["batch_id"], batch["review_version"])
    return settings, inbox, packet, md, body


def _controls():
    # Only synthetic controller tests. No production approvals.
    return dict(kind="synthetic_fixture", reference="f"*64, development=["1"*64], holdout=["2"*64, "3"*64],
                checks=[dict(group="2"*64, input="4"*64, kind="synthetic_fixture",
                             expected="6"*64, actual="6"*64),
                        dict(group="3"*64, input="5"*64, kind="synthetic_fixture", expected=None, actual=None)])


def _history(release):
    approval = fingerprint(release)
    event = {"authority": release["authority"], "review": release["review"], "recipe": release["recipe"],
             "previous": None, "from": None, "release": approval, "reason": "fixture test"}
    return {approval: release}, [event]


@pytest.mark.parametrize("occurrences", [1, 2])
@pytest.mark.parametrize("cross_year", [False, True])
@pytest.mark.parametrize("second_column", [False, True])
def test_reviewed_periodical_columns_reach_single_writer_without_crossing_into_letters(
        tmp_path, occurrences, cross_year, second_column):
    settings, inbox, item, md, body = _packet(tmp_path, occurrences, cross_year, second_column)
    frozen = sha(inbox.root / "authority/frozen.json")
    with closing(Coordinator(local._configuration(inbox, settings))) as c:
        release = review.freeze(**_controls(), authority=c.review.binding["id"], review=c.review.policy_sha256)
        registry, history = _history(release)
        kwargs = dict(index=c._baseline(), context=c.review, frozen=frozen, registry=registry, wall_millis=9)
        assert review.compile_plan(item, md, body, history=[], **kwargs) is None
        plan = review.compile_plan(item, md, body, history=history, **kwargs)
        hosts = ["www.acme.com"] * occurrences + (["www.beta.com"] if second_column else [])
        years = [1999, 2000] if cross_year else [1999]
        expected = {(host, year) for host in hosts for year in years}
        assert plan["trial"] == "T2" and plan["review_cost"] == dict(requests=0, bytes=0, wall_millis=9)
        assert [row["witness"]["hostname"] for row in plan["entries"]] == hosts
        assert plan["spec"]["entry_relation"] == "reviewed_website"
        assert all(row["witness"]["entry_relation"] == "reviewed_website" for row in plan["entries"])
        assert all(row["witness"]["entry_context"] in body.decode() for row in plan["entries"])
        assert plan == review.compile_plan(item, md, body, history=history, **kwargs)
        broken = deepcopy(plan)
        broken["entries"][0]["witness"]["entry_context"] = "ordinary reference"
        with pytest.raises(ValueError, match="unbound printed website field"):
            edition_awards.decisions(item, broken, c.review, frozen)
        decisions = edition_awards.decisions(item, plan, c.review, frozen)
        assert {(decision["hostname"], decision["year"]) for decision in decisions} == expected
        assert len(decisions) == len(expected)
        assert all(decision["evidence"]["kind"] == "reviewed_website" for decision in decisions)
        assert all(decision["initial_observation"]["year_evidence_for_target"] is False for decision in decisions)
        assert all(decision["evidence"]["witness"]["entry_context_locator"] for decision in decisions)
        assert len({decision["evidence_id"] for decision in decisions}) == len(expected)
        rollback = {**history[0], "previous": fingerprint(history[0]), "from": fingerprint(release),
                    "release": None, "reason": "fixture rollback"}
        assert review.compile_plan(item, md, body, history=history + [rollback], **kwargs) is None
        broken, actions = _history(dict(release, implementation="7"*64))
        with pytest.raises(ValueError, match="unapproved periodical"):
            review.compile_plan(item, md, body, history=actions, **dict(kwargs, registry=broken))
    assert not current(inbox.root)  # Compilation did not grant a write.
    path = tmp_path / "approved" / (fingerprint(plan) + ".json")
    save(path, plan)
    settled = edition_awards.settle(inbox, settings, path, fence=lambda: None)
    assert settled["net"] == len(expected)
    assert set(current(inbox.root)) == expected
    assert not edition_awards.settle(inbox, settings, path, fence=lambda: None)


def test_same_site_reviewed_for_three_consecutive_years_settles_three_annual_keys(tmp_path):
    started = None
    expected = set()
    for year in (1998, 1999, 2000):
        settings, inbox, item, md, body = _packet(tmp_path / str(year), year=year, started=started)
        started = settings, inbox
        frozen = sha(inbox.root / "authority/frozen.json")
        with closing(Coordinator(local._configuration(inbox, settings))) as c:
            release = review.freeze(**_controls(), authority=c.review.binding["id"], review=c.review.policy_sha256)
            registry, history = _history(release)
            plan = review.compile_plan(item, md, body, index=c._baseline(), context=c.review, frozen=frozen,
                                       registry=registry, history=history, wall_millis=9)
            decision, = edition_awards.decisions(item, plan, c.review, frozen)
            assert (decision["hostname"], decision["year"]) == ("www.acme.com", year)
        path = tmp_path / "annual-approved" / (fingerprint(plan) + ".json")
        save(path, plan)
        assert edition_awards.settle(inbox, settings, path, fence=lambda: None)["net"] == 1
        expected.add(("www.acme.com", year))
        assert set(current(inbox.root)) == expected
    assert not edition_awards.settle(inbox, settings, path, fence=lambda: None)


@pytest.mark.parametrize("bad", ["overlap", "both_positive", "wrong_result", "foreign_fixture", "stale"])
def test_no_release_without_independent_positive_and_negative_controls(bad):
    fixture = _controls()
    if bad == "overlap":
        fixture["holdout"].append(fixture["development"][0])
    elif bad == "both_positive":
        fixture["checks"][1].update(expected="8"*64, actual="8"*64)
    elif bad == "wrong_result":
        fixture["checks"][0].update(actual=None)
    elif bad == "foreign_fixture":
        fixture["kind"] = "recorded"
    else:
        fixture["reference"] = review.implementation()
    with pytest.raises(ValueError):
        review.freeze(**fixture, authority="a"*64, review="b"*64)
