"""Public markup contracts, rollback, coverage and optional real-corpus replay."""
import copy
import hashlib
import json
import os
from pathlib import Path
from urllib.parse import urlencode

import pytest

from creeperman.d140 import publisher_discovery as d

FORM = b"""<form action="/search" method="get">
<input name="search_text"><input name="search_lang_scope" value="dropdown">
<select name="selected_language"><option value="zh">Chinese</option>
<option value="en">English</option></select></form>"""
KEY = "工作室"
ROOT = d.query(KEY, "zh")
PLAN = d.partitions({"zh": [KEY, KEY]}, ())


def url(page, term=KEY, token="8e5e"):
    pairs = [("page", page), ("search_text", term)]
    pairs += [(k, "on") for k in ("si_title", "si_url", "si_desc", "lot_" * page + token)]
    return d.PRINT + "/search?" + urlencode(pairs)


def body(page, ids, *, next_url=None, total=3, count=5, term=KEY):
    details = "".join(f'<a href="/url/{i:024x}">View URL details</a>' for i in ids)
    following = f'<a href="{next_url.replace("&", "&amp;")}">Next</a>' if next_url else ""
    return (f'<title>Search Results for {term} - pastinter.net directory</title>'
            f'{details}<span>Page {page} of {total} ({count} results)</span>{following}').encode()


def loader(pages):
    return lambda site, u: pages.get(u)


def first():
    return {d.HOME: FORM, ROOT: body(1, [1, 2], next_url=url(2))}


def test_advance_restore_and_coverage(tmp_path):
    pages = first()
    state = d.discover(PLAN, loader(pages))
    [task] = d.ranked(state)
    assert task["url"] == url(2)
    assert task["parent"]["url"] == ROOT
    assert task["parent"]["sha256"] == hashlib.sha256(pages[ROOT]).hexdigest()
    assert task["parent"]["position"][0] == 1
    assert not d.ranked(state, reserved={task["key"]})
    assert not d.ranked(state, reserved={task["url"]})
    assert d.coverage(state)["known_remaining"] == 2
    path = tmp_path / "checkpoint.json"
    stamp = d.checkpoint(path, state)
    assert d.restore(path, expected=stamp) == state
    pages[url(2)] = body(2, [2, 3], next_url=url(3))
    latest = d.discover(PLAN, loader(pages), previous=d.restore(path))
    assert [t["url"] for t in latest["pending"]] == [url(3)]
    pages[url(3)] = body(3, [4])
    complete = d.discover(PLAN, loader(pages), previous=latest)
    assert complete == d.discover(PLAN, loader(pages))
    assert not complete["pending"] and d.coverage(complete)["complete"]
    assert d.coverage(complete)["unique_ids"] == 4
    assert d.coverage(complete)["rows"] == 5
    assert d.checkpoint(path, complete) != stamp
    with pytest.raises(ValueError):
        d.restore(path, expected=stamp)


def test_missing_parent_rewinds_without_splicing_old_children():
    pages = first()
    pages[url(2)] = body(2, [3, 4], next_url=url(3))
    previous = d.discover(PLAN, loader(pages))
    del pages[ROOT]
    rewind = d.discover(PLAN, loader(pages), previous=previous)
    assert [p["url"] for p in d.ranked(rewind)] == [ROOT]
    assert d.coverage(rewind)["unmeasured"] == 1
    pages[ROOT] = body(1, [1, 2], next_url=url(2, token="ab12"))
    changed = d.discover(PLAN, loader(pages), previous=previous)
    assert [p["url"] for p in d.ranked(changed)] == [url(2, token="ab12")]


def test_tamper_evident_parent_and_seen_digests():
    state = d.discover(PLAN, loader(first()))
    corrupt = copy.deepcopy(state)
    corrupt["pending"][0]["parent"]["sha256"] = "0" * 64
    corrupt["digest"] = d._hash(corrupt)
    with pytest.raises(ValueError, match="changed parent"):
        d.verify(corrupt)
    corrupt = copy.deepcopy(state)
    corrupt["seen_digest"] = "0" * 64
    corrupt["digest"] = d._hash(corrupt)
    with pytest.raises(ValueError, match="seen set"):
        d.verify(corrupt)
    corrupt = copy.deepcopy(state)
    next(iter(corrupt["pages"].values()))["data"] = {}
    with pytest.raises(ValueError):
        d.discover(PLAN, loader(first()), previous=corrupt)


def test_changed_declared_url_or_removed_gap_cannot_redirect_a_resume():
    bad = copy.deepcopy(PLAN)
    bad["searches"][0]["url"] = "https://unrelated.example.org/"
    with pytest.raises(ValueError, match="noncanonical"):
        d.discover(bad, loader(first()))
    state = d.discover(PLAN, loader(first()))
    state["pending"][0]["url"] = url(9)
    state["digest"] = d._hash(state)
    with pytest.raises(ValueError, match="parent link"):
        d.verify(state)
    state["pending"].clear()
    state["digest"] = d._hash(state)
    with pytest.raises(ValueError, match="incomplete"):
        d.verify(state)


def test_unavailable_language_is_scoped_to_its_partition():
    plan = d.partitions({"zh": [KEY], "ja": ["音楽"]}, ())
    state = d.discover(plan, loader(first()))
    assert [p["language"] for p in state["problems"]] == ["ja"]
    assert [p["url"] for p in d.ranked(state)] == [url(2)]


@pytest.mark.parametrize("href", [
    url(3), url(1), url(2, "软件"), url(2) + "&page=2", url(2) + "&admin=1",
    url(2).replace("dir.pastinter.net", "other.example.org"),
    url(2).replace("https:", "http:"), url(2).replace("/search", "/about"),
    url(2).replace("https://", "https://name@"), url(2) + "#track",
    "javascript:alert(1)", None,
])
def test_malicious_or_missing_next_is_a_gap(href):
    p = first()
    p[ROOT] = body(1, [1, 2], next_url=href)
    s = d.discover(PLAN, loader(p))
    assert len(s["problems"]) == 1 and not d.ranked(s)
    assert not d.coverage(s)["complete"]


def test_changes_in_partition_or_results_must_not_fast_forward():
    for bad in (body(2, [3, 4], next_url=url(3, token="abab")),
                body(2, [3, 4], next_url=url(3), count=6),
                body(2, [3], next_url=url(3)),
                body(3, [3]), body(2, [3, 4], next_url=url(3), term="other")):
        pages = first()
        pages[url(2)] = bad
        s = d.discover(PLAN, loader(pages))
        assert len(s["problems"]) == 1 and not d.ranked(s)
        assert d.coverage(s)["pages"] == 1


def test_credits_are_bound_and_zero_does_not_suppress_pagination():
    plan = d.partitions({"zh": [KEY, "教育"]}, ())
    pages = first()
    other = d.query("教育", "zh")
    pages[other] = body(1, [3, 4], next_url=url(2, "教育"), term="教育")
    state = d.discover(plan, loader(pages))
    credits = {p: dict(sha256=hashlib.sha256(pages[p]).hexdigest(), units=int(p == other))
               for p in (ROOT, other)}
    assert [p["term"] for p in d.ranked(state, credits=credits)] == ["教育", KEY]
    credits[other]["sha256"] = "f" * 64
    with pytest.raises(ValueError):
        d.ranked(state, credits=credits)
    pages[ROOT] = body(1, [], count=0, total=0)
    state = d.discover(plan, loader(pages), previous=state)
    assert d.coverage(state)["completed"] == 1
    assert [t["term"] for t in d.ranked(state)] == ["教育"]


def test_retained_receipt_requires_original_hash(tmp_path):
    directory = tmp_path / "print"
    directory.mkdir()
    checksum = hashlib.sha256(FORM).hexdigest()
    p = directory / (d.fingerprint(d.HOME) + ".json")
    data = dict(url=d.HOME, sha256=checksum, bytes=len(FORM), code=200)
    p.write_text(json.dumps(data))
    raw = directory / (checksum + ".body")
    raw.write_bytes(FORM)
    s = d.discover(PLAN, d.retained(tmp_path))
    assert d.ranked(s)[0]["url"] == ROOT
    raw.write_bytes(FORM[:-1] + b"X")
    assert d.discover(PLAN, d.retained(tmp_path), previous=s)["problems"]
    p.write_text(json.dumps(dict(data, code=503)))
    assert d.ranked(d.discover(PLAN, d.retained(tmp_path)))[0]["url"] == d.HOME


def test_operator_cli_resumes_and_filters_reserved_without_retiring_it(tmp_path, capsys):
    root = tmp_path / "observations"
    directory = root / "print"
    directory.mkdir(parents=True)
    for u, body in first().items():
        sha = hashlib.sha256(body).hexdigest()
        (directory / (sha + ".body")).write_bytes(body)
        (directory / (d.fingerprint(u) + ".json")).write_text(
            json.dumps(dict(url=u, code=200, bytes=len(body), sha256=sha)))
    terms, state, output, reserved = [tmp_path / name for name in ("terms", "state", "output", "busy")]
    terms.write_text(json.dumps({"zh": [KEY]}))
    reserved.write_text(json.dumps([url(2)]))
    args = ["--root", str(root), "--state", str(state), "--output", str(output),
            "--terms", str(terms), "--site", "print", "--years"]
    d.main(args + ["--reserved", str(reserved)])
    receipt = json.loads(capsys.readouterr().out)
    assert receipt["urls"] == 0 and receipt["pending"] == 1
    d.main(args + ["--expected", receipt["state_digest"]])
    assert json.loads(output.read_bytes()) == [url(2)]
    assert d.restore(state)["digest"] == receipt["state_digest"]
    with pytest.raises(ValueError):
        d.main(args + ["--expected", "a" * 64])


def scout(stamp, *, next_index=None):
    path = stamp[:4] + "/" + stamp[5:].replace("-", "")
    link = f'<a href="{next_index}" title="Go to next page">next</a>' if next_index else ""
    return ('<title>Issues of the Scout Report from all years | Internet Scout</title>'
            f'<a href="/report/{path}">The Scout Report -- Volume 7, Number 34 '
            f'<span class="date-display-single" content="{stamp}T00:00:00-06:00">{stamp}</span></a>'
            f'{link}').encode()


def test_scout_reaches_only_declared_year_without_invented_issue_dates():
    plan = d.partitions({}, [2001])
    pages = {d.ARCHIVE: scout("2002-01-11", next_index="/report/past?page=1")}
    s = d.discover(plan, loader(pages))
    assert [t["url"] for t in s["pending"]] == [d.ARCHIVE + "?page=1"]
    pages[d.ARCHIVE + "?page=1"] = scout("2001-09-14")
    s = d.discover(plan, loader(pages), previous=s)
    assert [t["url"] for t in s["pending"]] == [d.SCOUT + "2001/0914"]
    pages[d.SCOUT + "2001/0914"] = b"<title>The Scout Report -- Volume 7, Number 34 | Internet Scout</title>"
    s = d.discover(plan, loader(pages), previous=s)
    assert d.coverage(s)["years"]["2001"]["retained"] == 1


def test_catalog_reconciles_date_hash_ordinal_and_missing_legacy_sample():
    target = d.SCOUT + "1996/0105"
    page = scout("1996-01-05")
    listing = dict(edition="1996-01-05", index=d.ARCHIVE, position=0,
                   index_sha256=hashlib.sha256(page).hexdigest())
    def plan():
        return d.partitions({}, [1996], catalog=dict(indexed={target: listing}, previously_sampled=[target]))
    s = d.discover(plan(), loader({d.ARCHIVE: page}))
    assert s["sampled"][0]["url"] == target and not d.ranked(s)
    assert not d.coverage(s)["complete"]
    assert d.discover(plan(), loader({d.ARCHIVE: page + b" "}))["problems"]
    listing["position"] = 1
    assert d.discover(plan(), loader({d.ARCHIVE: page}))["problems"]
    listing["edition"] = "1997-01-05"
    with pytest.raises(ValueError):
        plan()


@pytest.mark.skipif(not os.getenv("D140_OBSERVATORIES"), reason="requires retained public responses")
def test_existing_corpus_replay():
    root = Path(os.environ["D140_OBSERVATORIES"])
    catalog = json.loads((root / "scout/catalog.json").read_bytes())
    plan = d.partitions(catalog=catalog)
    state = d.discover(plan, d.retained(root))
    overview = d.coverage(state)
    assert not state["problems"] and overview["pages"] >= 410
    assert len(overview["queries"]) == 151 and overview["unique_ids"] >= 3161
    assert sum(y["listed"] for y in overview["years"].values()) == 306
    assert sum(y["retained"] for y in overview["years"].values()) >= 304
    # Live collection may add pages while this test is running.
    pinned = {p["url"] for p in state["pages"].values()}
    read = d.retained(root)
    assert state == d.discover(plan, lambda s, u: read(s, u) if u in pinned else None, previous=state)
