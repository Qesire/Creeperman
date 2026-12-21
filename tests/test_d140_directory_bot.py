from __future__ import annotations

import hashlib
from copy import deepcopy

import pytest

from creeperman.d140 import directory_bot as bot
from creeperman.d140.common import fingerprint
from test_d140_publisher_directories import SEARCH, book, results

one, two, three, four = [str(i) * 64 for i in range(1, 5)]


def replay():
    return dict(recipe="pastinter-v1", authority=one, review=two, reference=three,
                development={three}, holdout={four},
                checks=[dict(input=two, group=four, expected=two, actual=two),
                        dict(input=three, group=four, expected=None, actual=None)])


def bound():
    name = "Internet Directory 2001"
    data = results(name)
    cat = ("<title>Books - pastinter.net directory</title><table>" + book(name) + "</table>").encode()
    task = dict(source_url=SEARCH, input=dict(sha256=hashlib.sha256(data).hexdigest(), bytes=len(data)),
                data_kind="synthetic", format="html", source_id="mock")
    rows = bot.publisher(task, data, catalog=cat)
    assert len(rows) == 1
    with pytest.raises(ValueError):
        bot.publisher(task, data + b"!", catalog=cat)
    packet = dict(source=task, authority=one, policy=two, batch=three, freeze=one, version=four,
                  parser=dict(sha256=two, bytes=1234), rule_version="v1",
                  rows=[[10, four, deepcopy(rows[0]["selector"]), "accepted"]])
    release = bot.freeze(**replay())
    return dict(slices=[packet], decisions=rows, release=release, approval=fingerprint(release), reviewer="reviewer")


def test_publish_and_rollback_only_this_recipe():
    args = bound()
    plans = bot.compile_plans(**args)
    assert len(plans) == 1 and plans[0]["spec"]["edition_year"] == 2000
    assert plans[0]["entries"][0]["witness"]["book"]["publication"] == "200012"
    old = args["approval"]
    registry = {old: args["release"]}
    event = dict(previous=None, authority=one, review=two, recipe="pastinter-v1",
                 release=old, reason="reviewed", **{"from": None})
    history = [event]
    assert list(bot.active(history, registry).values()) == [old]
    revert = dict(event, previous=fingerprint(event), release=None, reason="layout change", **{"from": old})
    assert list(bot.active([event, revert], registry).values()) == [None]
    with pytest.raises(ValueError):
        bot.active([event, revert, revert], registry)
    with pytest.raises(ValueError):
        bot.active([dict(event, authority=three)], registry)


@pytest.mark.parametrize("change", ["input", "year", "hash", "reference", "selector", "duplicate", "row", "policy"])
def test_drift_or_ambiguity(change):
    args = bound()
    packet, item = args["slices"][0], args["decisions"][0]
    if change == "input":
        packet["source"]["input"]["sha256"] = two
    elif change == "year":
        item["year"] = 2001
    elif change == "hash":
        args["approval"] = three
    elif change == "reference":
        item["witness"]["original_url"] = "http://else.example.org/"
    elif change == "selector":
        packet["rows"][0][2]["position"][0] += 1
    elif change == "duplicate":
        packet["rows"].append(packet["rows"][0])
    elif change == "row":
        packet["rows"][0][-1] = "rejected"
    elif change == "policy":
        packet["policy"] = four
    with pytest.raises(ValueError):
        bot.compile_plans(**args)


@pytest.mark.parametrize("reason", ["leak", "drift", "missing", "positive", "negative", "self"])
def test_bad_qa(reason):
    data = replay()
    if reason == "leak":
        data["development"].add(four)
    if reason == "drift":
        data["checks"][0]["expected"] = four
    if reason == "missing":
        data["holdout"].add(two)
    if reason == "positive":
        data["checks"].pop()
    if reason == "negative":
        data["checks"].pop(0)
    if reason == "self":
        data["reference"] = bot.implementation(data["recipe"])
    with pytest.raises(ValueError):
        bot.freeze(**data)
