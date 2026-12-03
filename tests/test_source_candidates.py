import hashlib
import json
from pathlib import Path

import pytest

from creeperman import source_candidates
from creeperman.source_frontier import Frontier, resource, spec


def test_source_queue_keeps_independent_witnesses_versions_and_review_state(tmp_path):
    path = tmp_path / "frontier.sqlite"
    f = Frontier(path)
    raw = (b'<a href="https://EXAMPLE.org:443/data/1998.cdx.gz#download">index</a>'
           b'<a href="https://example.org/data/1998.cdx.gz#readme">CDX</a>'
           b'<a href="https://listing.example.org/collections?edition=1997">1997 internet directory</a>'
           b'<a href="https://listing.example.org/collections?edition=1998">1998 internet directory</a>'
           b'<a href="https://gamestore.example.org/download.zip">game</a>'
           b'<a href="https://doi.org/10.1234/study">A paper about web archives</a>'
           b'<a href="https://commoncrawl.org/file.warc.gz">index</a>'
           b'<a href="https://game.example.org">Game of the year 1998</a>')
    root = "https://library.example.org/directory/index.html"
    with f.db:
        doc = f.import_document_bytes(raw, "html", root, "library")
        f.import_document_bytes(raw, "html", root, "library")
    queue = source_candidates.pending(f)
    assert len(queue) == 3
    c = queue[0]
    assert c["url"] == "https://example.org/data/1998.cdx.gz" and c["witnesses"] == 2
    w = c["witness"]
    assert w["source_sha256"] == hashlib.sha256(raw).hexdigest() and w["source_url"] == root
    assert w["parent"] == doc and w["observation"]["raw_url"].endswith(("#download", "#readme"))
    assert w["observation"]["position"][0] == 1
    assert {q["url"].split("=")[-1] for q in queue[1:]} == {"1997", "1998"}
    assert f.db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 0
    source_candidates.set_disposition(f, c["id"], "deferred", "needs a readable version inventory")
    f.close()

    f = Frontier(path)
    with f.db:
        f.import_document_bytes(raw, "html", root + "?edition=2", "library")
        for version in ("a" * 64, "b" * 64):
            line = json.dumps({"kind": "file_descriptor", "url": c["url"], "declared_sha256": version}).encode()
            f.import_document_bytes(line, "file-descriptors", root, "library")
    assert len(source_candidates.pending(f)) == 4
    assert source_candidates.pending(f, state="deferred")[0]["witnesses"] == 4
    source_candidates.set_disposition(f, c["id"], "pending", "publisher supplied an inventory")
    assert f.db.execute("SELECT count(*) FROM source_candidate_decisions").fetchone()[0] == 2
    f.export(tmp_path / "export")
    exported = [json.loads(row) for row in (tmp_path / "export/source_candidate_witnesses.jsonl").read_bytes().splitlines()]
    assert len(exported) == 10 and all("source_sha256" in row for row in exported)
    f.close()


def test_real_catalog_parse_queues_source_not_ordinary_paper(tmp_path):
    f = Frontier(tmp_path / "frontier.sqlite")
    seed = spec("datacite", "detail", "10.1234/dates")
    with f.db:
        f.enqueue(seed, "historical-catalog", 0, 10, "seed", "observed")
    item = {"data": {"id": seed["key"], "attributes": {
        "doi": seed["key"], "types": {"resourceTypeGeneral": "Dataset"},
        "titles": [{"title": "Historical web directory in 1997"}],
        "url": "https://publisher.example.org/collections/vol1"}}}
    raw = json.dumps(item).encode()
    f.run(providers=["datacite"], limit=1, interval=3, fetch=lambda url: (200, {}, raw))
    candidate, = source_candidates.pending(f)
    assert candidate["kind"] == "catalog_record" and candidate["url"] == item["data"]["attributes"]["url"]
    assert candidate["witness"]["source_url"].startswith("https://api.datacite.org/")
    assert candidate["witness"]["source_sha256"] == hashlib.sha256(raw).hexdigest()
    f.close()


def test_crossref_explicit_dataset_files_keep_their_own_parent_and_do_not_qualify_years(tmp_path):
    f = Frontier(tmp_path / "crossref.sqlite")
    items = []
    for key, kind, title in (("archive", "dataset", "Historical web graph 1999"),
                             ("other", "dataset", "Protein samples"),
                             ("paper", "journal-article", "Historical web graph 1999")):
        items.append({"DOI": "10.1234/" + key, "type": kind, "member": "fixture", "indexed": {},
                      "title": [title], "URL": "https://doi.org/10.1234/" + key,
                      "published": {"date-parts": [[2026]]},
                      "link": [{"URL": "https://data.example.org/" + key + "/part.csv",
                                "content-type": "text/csv", "content-version": "vor"}]})
    with f.db:
        f.enqueue(spec("crossref", "search", "historical web graph"), "research-data", 0, 10,
                  "seed", "configured public seed")
    raw = json.dumps({"message": {"items": items}}).encode()
    f.run(providers=["crossref"], limit=1, interval=0, fetch=lambda url: (200, {}, raw))
    candidate, = source_candidates.pending(f)
    assert candidate["kind"] == "source_file"
    assert candidate["url"] == "https://data.example.org/archive/part.csv"
    witness = candidate["witness"]["observation"]
    assert witness["record_id"] == "10.1234/archive"
    assert witness["metadata_content_type"] == "text/csv"
    assert witness["historical_year_verified"] is False
    assert "observed_year" not in witness
    assert candidate["witness"]["source_sha256"] == hashlib.sha256(raw).hexdigest()
    assert f.db.execute("SELECT count(*) FROM tasks").fetchone()[0] == 1
    f.close()


def test_backfill_resumes_with_live_inserts_and_ignores_replayed_documents(tmp_path):
    path = tmp_path / "frontier.sqlite"
    f = Frontier(path)
    # An old DB already has observations but has never initialized the queue.
    with f.db:
        f.db.execute("DELETE FROM settings WHERE key=?", (source_candidates.CURSOR,))
        for i in range(4):
            rec = resource("file_locator_hint", str(i), url=f"https://data.example.org/{i}.cdxj")
            f.db.execute("INSERT INTO observations VALUES(?,?,?,?)", ("legacy", str(i), "0", json.dumps(rec)))
    f.close()
    f = Frontier(path)
    assert source_candidates.harvest(f, 1) == {
        "scanned": 1, "new_candidates": 1, "new_witnesses": 1, "backfill_complete": False}
    with f.db:
        f.observe("aaa", "local_document", resource("file_locator_hint", "extra",
                  url="https://data.example.org/extra.warc.gz"), 1)
    f.close()
    f = Frontier(path)
    for expected in (False, True):
        assert source_candidates.harvest(f, 2)["backfill_complete"] is expected
    assert len(source_candidates.pending(f)) == 5 and source_candidates.harvest(f, 1)["scanned"] == 0
    with pytest.raises(ValueError, match="unknown"):
        source_candidates.set_disposition(f, "bad", "checked", "test")
    f.close()


def test_generic_file_inherits_its_own_catalog_record_across_a_multi_record_search(tmp_path):
    f = Frontier(tmp_path / "frontier.sqlite")
    # In a single response, the first file can be an official CC release, the
    # second an independent collection that compares itself to CC in prose.
    def item(number, title, description):
        return {"id": number, "metadata": {"title": title, "description": description},
                "files": [{"key": "part.warc.gz" if number == 1 else "volume.zip",
                           "links": {"content": f"https://mirror.example.org/{number}/" +
                                     ("part.warc.gz" if number == 1 else "volume.zip")}}]}
    response = {"hits": {"hits": [item(1, "Common Crawl December snapshot", "web archive"),
                                   item(2, "World Online Digest 1997", "Independent; compares to Common Crawl."),
                                   item(3, "Software patch", "release") ]}}
    with f.db:
        f.enqueue(spec("zenodo", "search", "web archive"), "paper-survey", 0, 10, "seed", "observed")
    f.run(providers=["zenodo"], limit=1, interval=3, fetch=lambda u: (200, {}, json.dumps(response).encode()))
    urls = {r["url"] for r in source_candidates.pending(f)}
    assert urls == {"https://zenodo.org/records/2", "https://mirror.example.org/2/volume.zip"}
    f.close()


def test_retained_originals_replay_without_refetch_or_double_queue(tmp_path):
    from pathlib import Path
    from creeperman.core import canonical

    receipt = Path(__file__).resolve().parents[1] / "audit/discovery_live_20261128.json"
    observations = json.loads(receipt.read_bytes())["original_file_descriptors"]
    manifest = b"".join(map(canonical, observations))
    frontier = Frontier(tmp_path / "frontier.sqlite")
    url = "https://github.com/Qesire/Creeperman/blob/c10686b26a8d304ba453807d9f0a41efa2921cbb/audit/discovery_live_20261128.json"
    for _ in range(2):
        with frontier.db:
            frontier.import_document_bytes(manifest, "file-descriptors", url, "retained-catalog-receipt")
        rows = source_candidates.pending(frontier)
        assert {row["url"] for row in rows} == {obs["url"] for obs in observations}
        assert all(row["witnesses"] == 1 and row["witness"]["source_sha256"] == hashlib.sha256(manifest).hexdigest() for row in rows)
    assert frontier.db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 0
    frontier.close()


def test_finding_aid_sections_keep_collections_without_absorbing_tools_or_secondary_links(tmp_path):
    f = Frontier(tmp_path / "finding.sqlite")
    raw = b"""
    <h1>Archival <i>tools</i></h1>
    <h2>Tools &amp; software</h2><h3>Acquisition</h3>
    <ul><li><a href="https://repo.example.org/scanner">Web archive toolkit</a> - software.</li></ul>
    <h2>Research datasets</h2><h3>North America</h3>
    <ul><li><a href="https://repository.example.org/collection/9">Project Alpha</a> - 1997 records.
        <a href="https://other.example.org/credit">Contributor</a></li>
    <li><a href="https://repo.example.org/snap">Measurement A</a> - reachability probes for 2024.</li>
    <li><a href="https://data.commoncrawl.org/">Index</a> - public corpus.</li></ul>
    <h2>Blogs and training</h2><ul><li><a href="https://publisher.example.org/web-archive">Web archive</a> - course.</li></ul>"""
    with f.db:
        f.import_document_bytes(raw, "html", "https://catalog.example.org/index", "archive")
    c, = source_candidates.pending(f)
    assert c["url"] == "https://repository.example.org/collection/9"
    obs = c["witness"]["observation"]
    assert obs["section_headings"] == ["Archival tools", "Research datasets", "North America"]
    assert "1997 records." in obs["item_context"] and "2024" not in obs["item_context"]
    later, = source_candidates.pending(f, state="deferred")
    assert later["url"] == "https://repo.example.org/snap" and "post-2001" in later["reason"]
    f.close()


def test_backfill_recovers_heading_and_description_from_legacy_retained_html(tmp_path):
    state = tmp_path / "legacy-source.sqlite"
    f = Frontier(state)
    html = b'<h2>Collections</h2><ul><li><a href="/alpha">Alpha</a> - first edition 1996</li></ul>'
    url = "https://catalog.example.org/"
    with f.db:
        parent = f.import_document_bytes(html, "html", url, "archives")
        f.db.execute("DELETE FROM settings WHERE key=?", (source_candidates.CURSOR,))
        f.db.execute("DELETE FROM source_candidate_witnesses")
        f.db.execute("DELETE FROM source_candidates")
        f.db.execute("""UPDATE observations SET body=json_remove(body,'$.section_headings','$.item_context','$.primary_item_link')
                        WHERE parent=?""", (parent,))
    f.close()
    f = Frontier(state)
    rebuilt = source_candidates.harvest(f, 2)
    assert rebuilt["scanned"] == rebuilt["new_candidates"] == 1 and rebuilt["backfill_complete"]
    c, = source_candidates.pending(f)
    assert c["witness"]["source_sha256"] == hashlib.sha256(html).hexdigest()
    assert c["witness"]["observation"]["section_headings"] == ["Collections"]
    assert c["witness"]["observation"]["position"] == [1, 28]
    f.close()


def test_catalog_discriminates_archival_contents_from_method_citations_and_peripheral_tags(tmp_path):
    f = Frontier(tmp_path / "catalog.sqlite")
    def record(i, title, desc="", subjects=(), kind="Dataset", restricted=False):
        return {"id": f"10.1234/test.{i}", "attributes": {
            "types": {"resourceTypeGeneral": kind}, "titles": [{"title": title}],
            "descriptions": [{"description": desc}], "subjects": [{"subject": s} for s in subjects],
            "url": f"https://catalog.example.org/{i}", "rightsList": [
                {"rightsUri": "info:eu-repo/semantics/restrictedAccess"}] if restricted else []}}
    sample = [
        record(1, "Soil temperatures", "This metadata was generated from a web crawl of the project site."),
        record(2, "Pollinator records", "Provides occurrence data. References: Web Archive inventory.",
               ["pollinators", "web archive", "species occurrence"]),
        record(3, "Regional Press [WARC 1999–2019]", restricted=True),
        record(4, "Regional Press", subjects=["Web crawling", "Web archive", "Digital history"]),
        record(5, "Collection Gamma", "The collection contains archived websites from regional institutions.", kind="Collection"),
        record(6, "WARC research", kind="JournalArticle"),
        record(7, "Regional Directory", subjects=["Web archive"]),
    ]
    raw = json.dumps({"data": sample}).encode()
    task = spec("datacite", "search", "historical web records")
    with f.db:
        f.enqueue(task, "original-crawl", 0, 10, "seed", "observed")
    f.run(providers=["datacite"], limit=1, interval=3, fetch=lambda u: (200, {}, raw))
    assert {c["url"] for c in source_candidates.pending(f)} == {f"https://catalog.example.org/{i}" for i in (4, 5, 7)}
    restricted, = source_candidates.pending(f, state="deferred")
    assert restricted["url"].endswith("/3") and "restricted access" in restricted["reason"]
    with f.db:
        # Before subject-aware parsing, the original response was retained but
        # its indexed rows omitted those fields.
        f.db.execute("DELETE FROM settings WHERE key=?", (source_candidates.CURSOR,))
        f.db.execute("INSERT OR IGNORE INTO settings VALUES('source-candidates-backfill-v2','null')")
        f.db.execute("UPDATE observations SET body=json_remove(body,'$.subjects') WHERE json_extract(body,'$.provider')='datacite'")
    f.close()
    f = Frontier(tmp_path / "catalog.sqlite")
    while not source_candidates.harvest(f, 3)["backfill_complete"]:
        pass
    assert {c["url"] for c in source_candidates.pending(f)} == {f"https://catalog.example.org/{i}" for i in (4, 5, 7)}
    f.close()


def test_publisher_dataset_page_excludes_contact_license_and_footer_and_keeps_parent(tmp_path):
    f = Frontier(tmp_path / "publisher.sqlite")
    raw = b"""
    <h3>Datasets</h3><p><a href="/help">Any questions?</a></p>
    <h1>Regional Archive Dataset</h1>
    <p>The <a href="/catalog/parent">selective archive</a> contains this collection.</p>
    <p><a href="/credits">University of Somewhere</a> produced the catalog.</p>
    <h2>Download</h2><ul><li><a href="/inventory.tsv">web directory inventory</a></li></ul>
    <h2>License</h2><p><a href="/rights/terms" rel="license">Permissions</a></p>
    <h2>Collections</h2><ul><li><a href="/north">Northern series</a></li></ul>
    <p><a href="/agency" rel="dct:publisher">Public Web Archive</a></p>
    <nav><ul><li><a href="/navigation">Data projects</a></li></ul></nav>
    <footer><p>Published by <a href="/publisher">Regional archive</a></p></footer>"""
    with f.db:
        f.import_document_bytes(raw, "html", "https://local.example.org/record", "publisher")
    assert {c["url"] for c in source_candidates.pending(f)} == {
        "https://local.example.org/catalog/parent", "https://local.example.org/inventory.tsv", "https://local.example.org/north"}
    assert f.db.execute("SELECT count(*) FROM observations").fetchone()[0] == 9
    f.close()


def test_archival_derivative_metadata_and_real_file_links_do_not_promote_dates_or_software(tmp_path):
    f = Frontier(tmp_path / "derivatives.sqlite")
    def record(number, title, files, *, desc="", type_="dataset"):
        return {"id": number, "metadata": {"title": title, "description": desc,
                 "publication_date": "2023-04-08", "resource_type": {"type": type_}}, "files": [
            {"key": name, "links": {"content": f"https://catalog.example.org/{number}/{i}/content"},
             "checksum": f"md5:{i:032x}"} for i, name in enumerate(files)]}
    desc = ("The Web Archive derivatives were created using Archives Unleashed. The package is vol-parquet.tar.gz. "
            "Domains: domain, count. Web pages: crawl_date, url, content. Web graph: crawl_date, src, dest.")
    records = [
        record(1, "Web archive collection derivatives", ["vol-parquet.tar.gz", "domain-counts.parquet.gz",
               "web-graph.csv.gz", "collection-toolkit.zip"], desc=desc),
        record(2, "Web archive collection derivatives (2014–2018)", ["pages.parquet"], desc=desc),
        record(3, "Weather temperatures", ["weather.parquet", "weather.parquet.gz"]),
        record(4, "Web archive toolkit", ["demo.parquet", "archive.zip"], desc=desc, type_="software"),
    ]
    cfg = json.loads((Path(__file__).resolve().parents[1] / "config/source_frontier_seeds.json").read_bytes())
    seed = next(x for x in cfg["seeds"] if x["family"] == "archives-unleashed-derivatives" and x["provider"] == "zenodo")
    with f.db:
        f.enqueue(spec("zenodo", "search", seed["key"]), seed["family"], 0, 5, "seed", "configured")
    raw = json.dumps({"hits": {"hits": records}}).encode()
    f.run(providers=["zenodo"], limit=1, interval=3, fetch=lambda u: (200, {}, raw))
    ready = {c["url"]: c for c in source_candidates.pending(f)}
    assert set(ready) == {"https://zenodo.org/records/1", "https://catalog.example.org/1/0/content",
                          "https://catalog.example.org/1/2/content"}
    obs = ready["https://zenodo.org/records/1"]["witness"]["observation"]
    assert obs["derivative_hints"] == {"named_files": ["vol-parquet.tar.gz"],
        "declared_table_shapes": ["domain_counts", "crawl_date_url", "crawl_date_src_dest"]}
    assert obs["historical_year_verified"] is False
    late = {c["url"]: c["reason"] for c in source_candidates.pending(f, state="deferred")}
    assert "aggregate" in late["https://catalog.example.org/1/1/content"]
    assert "post-2001" in late["https://zenodo.org/records/2"]
    assert "post-2001" in late["https://catalog.example.org/2/0/content"]
    assert len(late) == 3
    f.close()


def test_parquet_link_needs_archival_context(tmp_path):
    f = Frontier(tmp_path / "links.sqlite")
    raw = b'''<h2>Equipment</h2><ul><li><a href="/bookings.parquet">Table</a></li></ul>
    <h2>Research web archive</h2><ul><li><a href="/capture.parquet.zst">Table</a></li></ul>'''
    with f.db:
        f.import_document_bytes(raw, "html", "https://catalog.example.org/index", "research")
    c, = source_candidates.pending(f)
    assert c["kind"] == "archive_derivative" and c["url"] == "https://catalog.example.org/capture.parquet.zst"
    f.close()
