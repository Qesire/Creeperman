"""Discovery receipts must lead to the exact reviewed HTML row, not a guessed host."""
from copy import deepcopy
import hashlib

import pytest

from creeperman import extract, source_review
from creeperman.d140 import directory_bot as bot, publisher_discovery as d, publisher_stream as stream
from creeperman.d140.common import fingerprint, save
from test_d140_directory_bot import bound
from test_d140_publisher_directories import BOOKS, DETAIL, ISSUE, LINK, NUMBERED, SITE, book, report, results
from test_d140_publisher_discovery import FORM, scout
from test_d140_publisher_stream import Index

SEARCH = d.query("music", "en")
YEARS = {2000: "a" * 64, 2001: "b" * 64}


def retain(root, url, raw, at=1):
    path = root / ("print" if url.startswith(d.PRINT) else "scout")
    path.mkdir(exist_ok=True)
    sha = hashlib.sha256(raw).hexdigest()
    save(path / (fingerprint(url) + ".json"), dict(url=url, sha256=sha, bytes=len(raw), code=200, at=at))
    (path / (sha + ".body")).write_bytes(raw)


def prepare(root):
    retain(root, d.HOME, FORM)
    retain(root, BOOKS, ("<title>Books - pastinter.net directory</title><table>"
                         + book("First") + book("Second", "200112") + "</table>").encode())
    # Two partitions reference the same details. One is absent locally.
    for term in ("music", "song"):
        links = "".join(f'<a href="/url/{c*24}">View URL details</a>' for c in "ab")
        raw = results("First").replace(b"for music", b"for " + term.encode())
        retain(root, d.query(term, "en"), raw + (links + "<span>Page 1 of 1 (2 results)</span>").encode())
    rows = "".join(f"<tr><td>{name}</td><td>URL Title: Music</td></tr>" for name in ("First", "Second"))
    detail = (f'<title>Details for {SITE} - pastinter.net directory</title>'
              f'<h3>Details for <tt>{SITE}</tt></h3><a href="{SITE}">Visit live</a>'
              '<table><thead><tr><th>Book Title</th><th>URL Information in book</th></tr></thead>'
              f'<tbody>{rows}</tbody></table>').encode()
    retain(root, DETAIL, detail, at=2)
    retain(root, d.PRINT + "/url/" + "c"*24, detail, at=3)  # No search edge.
    plan = d.partitions({"en": ["music", "song"]}, ())
    state = d.discover(plan, d.retained(root))
    assert d.coverage(state)["complete"]
    return state


def packet(root, url):
    raw = d.retained(root)("print", url)
    item = bound()["slices"][0]
    item["source"].update(source_url=url, input=dict(sha256=hashlib.sha256(raw).hexdigest(), bytes=len(raw)))
    item["batch"] = fingerprint(url)
    item["rows"] = [[line, fingerprint(row), source_review.directory_entry_selector(row), "accepted"]
                    for line, row in enumerate(extract.html_clues(raw.decode(), url, None, "document"), 1)
                    if row.get("hostname") == "music.example.org"]
    assert type(item["rows"][0][2]["position"][0]) is int
    return item


def project(root, state, **kwargs):
    return stream.project_retained(root / "cache", Index(), root=root, state=state, years=YEARS,
                                   prior=kwargs.pop("prior", set()), **kwargs)


def test_witnessed_local_details_and_exact_alternates_reach_compiler(tmp_path):
    state = prepare(tmp_path)
    before = deepcopy(state)
    all_rows = project(tmp_path, state)
    assert state == before and not d.ranked(state)
    assert all_rows["counts"]["pages"] == 3 and all_rows["counts"]["entries"] == 4
    assert [r["url"] for r, _, _ in all_rows["entries"]] == [DETAIL, DETAIL]
    assert sum(c["units"] for c in all_rows["credits"].values()) == 2

    slices = [packet(tmp_path, SEARCH)]
    arguments = dict(bound(), slices=slices, decisions=[e for _, e, _ in all_rows["entries"]])
    with pytest.raises(ValueError, match="missing or ambiguous"):
        bot.compile_plans(**arguments)
    for expected in ([2000], [2000, 2001]):
        selected = project(tmp_path, state, slices=slices)
        assert selected["performance"] == {"hits": 3}
        assert selected["credits"] == all_rows["credits"]
        assert selected["counts"]["unmatched"] == 2 - len(expected)
        assert selected["unmatched"] == ([[2001, "music.example.org"]] if len(expected) == 1 else [])
        decisions = [e for _, e, _ in selected["entries"]]
        plans = bot.compile_plans(**dict(arguments, decisions=decisions))
        assert [p["spec"]["edition_year"] for p in plans] == expected
        assert all(p["batch"] == slices[-1]["batch"] for p in plans)
        if len(slices) == 1:
            slices.append(packet(tmp_path, DETAIL))
    assert not project(tmp_path, state, slices=slices, settled={(2000, "music.example.org")},
                       prior={(2001, "music.example.org")})["entries"]
    with pytest.raises(ValueError, match="inactive"):
        bot.compile_plans(**dict(arguments, approval="e"*64))


@pytest.mark.parametrize("change", ["ambiguous", "different_position", "wrong_hash", "wrong_size", "rejected"])
def test_same_hostname_cannot_replace_exact_accepted_parser_row(tmp_path, change):
    state = prepare(tmp_path)
    item = packet(tmp_path, SEARCH)
    if change == "ambiguous":
        item["rows"] *= 2
    elif change == "different_position":
        item["rows"][0][2]["position"][0] += 1
    elif change == "wrong_hash":
        item["source"]["input"]["sha256"] = "d"*64
    elif change == "wrong_size":
        item["source"]["input"]["bytes"] += 1
    else:
        item["rows"][0][-1] = "rejected"
    result = project(tmp_path, state, slices=[item])
    assert not result["entries"] and result["counts"]["unmatched"] == 2


def test_reject_changed_receipt_and_rehashed_unwitnessed_id(tmp_path):
    state = prepare(tmp_path)
    page = next(p for p in state["pages"].values() if p["kind"] == "search")
    page["data"]["ids"][0] = "c"*24
    page["digest"] = d._hash(page)
    state["seen_digest"] = d._seen(state["pages"])
    state["digest"] = d._hash(state)
    with pytest.raises(ValueError, match="changed discovery"):
        project(tmp_path, state)
    state = d.discover(state["plan"], d.retained(tmp_path))
    raw = d.retained(tmp_path)("print", DETAIL)
    (tmp_path / "print" / (hashlib.sha256(raw).hexdigest() + ".body")).write_bytes(raw + b"!")
    with pytest.raises(ValueError, match="changed original"):
        project(tmp_path, state)


def test_scout_issue_needs_no_print_catalogue(tmp_path):
    retain(tmp_path, d.ARCHIVE, scout("2001-09-14"))
    retain(tmp_path, ISSUE, report(NUMBERED + LINK))
    listing = dict(edition="2001-09-14", index=d.ARCHIVE, position=0,
                   index_sha256=hashlib.sha256(scout("2001-09-14")).hexdigest())
    plan = d.partitions({}, [2001], catalog=dict(indexed={ISSUE: listing}))
    state = d.discover(plan, d.retained(tmp_path))
    [(receipt, entry, _)] = project(tmp_path, state)["entries"]
    assert receipt["url"] == ISSUE and entry["year"] == 2001
    state["plan"]["indexes"][d.ARCHIVE]["sha256"] = "d"*64
    state["digest"] = d._hash(state)
    with pytest.raises(ValueError, match="wrong Scout catalog original"):
        project(tmp_path, state)


@pytest.mark.parametrize("url,years", [(SEARCH, {2000}), (DETAIL, {2000, 2001})])
def test_retained_html_through_real_worker_approval_and_material_ledger(tmp_path, url, years, monkeypatch):
    pytest.importorskip("zstandard")
    from contextlib import closing
    from pathlib import Path
    import time

    from d140_document_support import Documents, ref, source
    from test_d140_directory_bot import replay
    from test_d140_edition_awards import request
    from test_d140_issue_growth_review import _history
    from test_d140_local import current, start
    from creeperman.d140 import edition_awards, local, portal, productivity
    from creeperman.source_settlement import Coordinator

    state = prepare(tmp_path)
    raw = d.retained(tmp_path)("print", url)
    _, cfg, inbox = start(tmp_path, cold=False, records=256)
    cloud = Documents(tmp_path/"cloud", limits=inbox.limits, hosts=["dir.pastinter.net"])
    cloud.retain(raw)
    task = source("html", raw, source_url=url, source_id="pastinter-page-fixture")
    assert cloud.submit(task, online=False)["state"] == "READY"
    done = cloud.worker.tick()
    assert done["state"] == "complete" and not done["cost"]["requests"]
    cfg["source_review"]["rules"][0]["input_sha256"] = ref(raw)["sha256"]
    inbox.pull(cloud.central, {"w": cloud.box})
    batch, = local.consume(inbox, cfg, processes=1)["batches"]
    key = batch["batch_id"], batch["review_version"]
    cache = tmp_path/"projection"
    with closing(Coordinator(local._configuration(inbox, cfg))) as c:
        release = bot.freeze(**dict(replay(), authority=c.review.binding["id"], review=c.review.policy_sha256))
        registry, history = _history(release)
        args = dict(root=tmp_path, state=state, inbox=inbox, batches=[key], context=c.review,
                    index=c._baseline(), registry=registry, reviewer="synthetic reviewer")
        assert not stream.compile_retained(cache, history=[], **args)["plans"]
        with pytest.raises(ValueError, match="stale"):
            stream.compile_retained(cache, history=history, **dict(args, batches=[(key[0], "0"*64)]))
        first = stream.compile_retained(cache, history=history, **args)
        plans = first["plans"]
        assert first["counts"]["unmatched"] == 2 - len(years)
        assert {plan["spec"]["edition_year"] for plan in plans} == years
        assert all(plan["review_cost"]["wall_millis"] > 0 for plan in plans)
        assert not current(inbox.root)
        # Refreshing the same measurement must not change an approval.
        readings = iter([0, 1000 * 10**9] * len(plans))
        monkeypatch.setattr(stream, "monotonic_ns", lambda: next(readings))
        assert stream.compile_retained(cache, history=history, **dict(args, batches=[key, key]))["plans"] == plans
        item = edition_awards.packet(inbox, *key)
        path = Path(item["parser_cache"]["path"])
        original = path.read_bytes()
        path.write_bytes(original.replace(b"music.example.org", b"wrong.example.org"))
        with pytest.raises(ValueError):
            stream.compile_retained(cache, history=history, **args)
        path.write_bytes(original)

    for plan in plans:
        approved = request(tmp_path, plan)
        assert edition_awards.settle(inbox, cfg, approved, fence=lambda: None)["net"] == 1
        assert not edition_awards.settle(inbox, cfg, approved, fence=lambda: None)
    assert set(current(inbox.root)) == {("music.example.org", y) for y in years}
    with portal.readonly(inbox.root/"authority/ledger.sqlite") as db:
        ledger = productivity.ledger(db, time.time()+1)
    assert ledger["materials"]["pastinter-v1"]["line"] == [*ledger["totals"]["line"], len(years)]
