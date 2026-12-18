"""A directory manifest is configuration, not an ordinary download grant."""
from contextlib import closing
import json

import pytest

from creeperman import source_inspection, source_intake, source_research_assets
from creeperman.core import canonical
from creeperman.source_frontier import Frontier
from creeperman.source_hub import open_server
from creeperman.source_queue import SourceQueue
from creeperman.source_worker import Hub
from test_source_intake import import_files
from test_source_worker_pipeline import TOKEN, serving

ORIGINAL = "https://catalog.example/opaque.iso"
FINAL = "https://cdn.example/opaque.iso"
SIBLING = "https://catalog.example/sibling.iso"


def manifest():
    return {"schema": source_research_assets.SCOPED_SCHEMA, "assets": [{
        "id": "observed-iso", "family": "historical-web", "citations": [ORIGINAL],
        "operations": [{"kind": "iso_directory_range", "status": "open", "url": ORIGINAL,
                        "operator": "iso-directory-range-v1", "scope": "one-identified-directory-sector",
                        "directory_range": {"directory_path": "/INTERNET/SITES", "byte_offset": 450560,
                            "byte_length": 2048, "object_size": 579969024, "strong_etag": '"fixture-v1"',
                            "validator_url": FINAL, "max_redirects": 1, "locator_receipt_sha256": "1" * 64}}]}]}


@pytest.mark.parametrize("key,bad,message", [
    ("byte_offset", 450561, "complete 2048-byte sector"),
    ("byte_length", 4096, "complete 2048-byte sector"),
    ("object_size", 452607, "complete 2048-byte sector"),
    ("directory_path", "/INTERNET/../SITES", "exact original ISO directory"),
    ("validator_url", "http://cdn.example/opaque.iso", "canonical HTTPS"),
    ("strong_etag", 'W/"weak"', "strong ETag"),
    ("max_redirects", 2, "one exact redirect"),
    ("locator_receipt_sha256", "f" * 63, "receipt digest"),
    ("observed_year", 1998, "invalid ISO directory range declaration"),
])
def test_directory_declaration_rejects_unbound_or_expanded_scopes(key, bad, message):
    conf = manifest()
    conf["assets"][0]["operations"][0]["directory_range"][key] = bad
    with pytest.raises(ValueError, match=message):
        source_research_assets.validate(conf)


def test_scoped_declaration_requires_new_schema_and_unique_representation():
    conf = manifest()
    source_research_assets.validate(conf)
    with pytest.raises(ValueError, match="requires historical-source-assets-v2"):
        source_research_assets.validate({**conf, "schema": source_research_assets.SCHEMA})
    asset = conf["assets"][0]
    conf["assets"].append({**asset, "id": "separate-conflicting-owner"})
    with pytest.raises(ValueError, match="overlapping active"):
        source_research_assets.validate(conf)


def test_directory_scope_blocks_existing_ordinary_lease_and_alias_until_withdrawn(tmp_path):
    source = tmp_path / "source.sqlite"
    with closing(Frontier(source)) as frontier:
        import_files(frontier, *({"url": url, "title": "Historical website original", "format": "ISO Image",
                                  "source_role": "original", "size": 579969024}
                                 for url in (ORIGINAL, FINAL, SIBLING)))
        candidates = dict(frontier.db.execute("SELECT url,id FROM source_candidates"))
    with closing(SourceQueue(tmp_path / "hub", source)) as queue:
        assert queue.intake()["enqueued"] == 3
        items = {row["task"]["source_url"]: row for row in queue.claim(
            "fixture", 3, ["iso9660"], "before-scope", inspection_capable=True)["items"]}
        assert items.keys() == {ORIGINAL, FINAL, SIBLING}
        with closing(Frontier(source)) as frontier:
            source_research_assets.install(frontier, manifest())
            for url in (ORIGINAL, FINAL):
                candidate = source_intake.candidate_admission(frontier.db, candidates[url])
                assert candidate["reason"] == "inspection_range_capability_wait" and not candidate["allowed"]
                assert candidate["target_years"] == []
        assert queue.intake()["changed_candidates"] == 2
        for url in (ORIGINAL, FINAL):
            item = items[url]
            with pytest.raises(ValueError, match="inspection_range_capability_wait"):
                queue.require_admission(item["task"], job=item["id"], allow_inspection=True)
        sibling = items[SIBLING]
        assert queue.require_admission(sibling["task"], job=sibling["id"])["action"] == "consume"
        with pytest.raises(ValueError, match="inspection_range_capability_wait"):
            queue.require_admission({**sibling["task"], "download_url": FINAL}, job=sibling["id"])
        with pytest.raises(ValueError, match="inspection_range_capability_wait"):
            queue.require_admission(sibling["task"], job=sibling["id"], request_url=FINAL)
        assert source_inspection.range_permit(queue, "fixture", sibling["token"], FINAL, "bytes=450560-452607",
                                              request_id="scope-fence") == {
            "allowed": False, "reason": "inspection_range_capability_wait"}
        permit_calls = []

        class Gate:
            def close(self):
                pass

            def bind_source(self, *args):
                pass

            def permit(self, *args, **kwargs):
                permit_calls.append((args, kwargs))
                return {"allowed": True}

        with serving(open_server(source, tmp_path / "hub", TOKEN, port=0, gate_factory=lambda *a, **kw: Gate())) as server:
            with closing(Hub(f"http://127.0.0.1:{server.server_port}", TOKEN)) as client:
                request = {"worker":"fixture", "token":sibling["token"], "url":FINAL, "request_id":"redirect-fence"}
                with client._request("POST", "/v1/permit", canonical(request), {"Content-Type":"application/json"}) as response:
                    assert response.status == 400
                    assert "inspection_range_capability_wait" in json.loads(response.read())["error"]
                assert client.call("inspection-permit", {**request,"range_header":"bytes=450560-452607"}) == {
                        "allowed":False,"reason":"inspection_range_capability_wait", "inspection_ungranted":False,
                        "inspection_defer_supported":True}
        assert not permit_calls
        with closing(Frontier(source)) as frontier:
            source_research_assets.install(frontier, {"schema":source_research_assets.SCOPED_SCHEMA,"assets":[]})
        assert queue.intake()["changed_candidates"] == 2
        original = items[ORIGINAL]
        assert queue.require_admission(original["task"], job=original["id"])["action"] == "consume"
