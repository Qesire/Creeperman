"""Verify source-bound exact sampling inside the existing owner."""
from contextlib import closing
import hashlib
import json

import pytest

from creeperman.core import canonical
from creeperman.cdx import FIELDS
from creeperman.source_capture_evidence import export
from creeperman.source_capture_intent import SCHEMA
from creeperman.source_settlement import Coordinator
from test_source_capture_evidence import lane
from test_source_settlement import configured  # noqa: F401

URL = "http://new.com/page"
WRONG_PATH = "http://new.com/elsewhere"


@pytest.fixture
def owner_config(configured):
    config, _, _ = configured
    with closing(Coordinator(config)):
        yield config


def packet(tmp_path):
    path = tmp_path / "exact.json"
    raw = b'<a href="page.htm" tppabs="http://new.com/page">Home News</a>'
    start = raw.index(URL.encode())
    path.with_suffix(".html").write_bytes(raw)
    path.write_bytes(canonical({
        "schema": SCHEMA, "observed_year": None, "exact_hostname": "new.com",
        "original_url": URL, "target_years": [1996, 1997], "same_host_fallback": False,
        "source": {"url": "https://archive.org/download/example/example.iso",
                   "validator_url": "https://stored.archive.org/example/example.iso",
                   "provider_declared_sha1": "1" * 40, "strong_etag": '"sample"', "object_bytes": 1000},
        "member": {"path": "/WEB/INDEX.HTM;1", "extent_inclusive": [100, 99 + len(raw)],
                   "sha256": hashlib.sha256(raw).hexdigest()},
        "locator": {"tag": "a", "attribute": "href", "attribute_source": "tppabs", "role": "rewritten navigation",
                    "relative_href": "page.htm", "position": [1, 0], "url_span_half_open": [start, start + len(URL)]},
    }))
    return path


class Index:
    def __init__(self):
        self.calls = []

    def fetch(self, endpoint, params):
        assert endpoint == "https://web.archive.org/cdx/search/cdx"
        assert params["url"] == URL and params["matchType"] == "exact" and params["limit"] == 4
        year = int(params["from"][:4])
        assert params["to"] == f"{year}1231235959"
        self.calls.append(year)
        rows = [[f"{year}0101000000", WRONG_PATH, "200", "text/html", "A" * 32, "123"]]
        if year == 1996:
            rows.append(["19960102000000", URL, "200", "text/html", "B" * 32, "321"])
        return {"state": "received", "requests": 1, "http_status": 200}, canonical([FIELDS, *rows])


def test_owner_binds_exact_captures_to_the_retained_navigation_only(owner_config, tmp_path):
    index = Index()
    with closing(lane(tmp_path, owner_config, index)) as owner:
        owner.exact_intent = packet(tmp_path)
        first, second, last = (owner.tick() for _ in range(3))
        assert first["exact_intent"]["enqueued"] == 2 and first["probe"]["state"] == "potential_witness"
        assert second["exact_intent"]["reused"] and second["probe"]["state"] == "exact_path_mismatch"
        assert last["probe"] is None and index.calls == [1996, 1997]
        rows = dict(owner.db.execute("SELECT year,state FROM targets"))
        assert rows == {1996: "exact_intent_review", 1997: "lookup_incomplete"}
        out = tmp_path / "evidence.jsonl"
        result = export(owner.state, out)
        candidate = json.loads(out.read_text())
        assert result["dispositions"] == {"retained_exact_reference_review": 1}
        assert candidate["original_url"] == URL and candidate["discovery_origin"]["year_basis"] == "operator_query_scope"
        assert candidate["discovery_origin"]["member_ref"]["sha256"] == candidate["discovery_origin"]["native_member"]["sha256"]


def test_bad_member_cannot_enqueue_or_make_a_provider_request(owner_config, tmp_path):
    index = Index()
    with closing(lane(tmp_path, owner_config, index)) as owner:
        owner.exact_intent = packet(tmp_path)
        owner.exact_intent.with_suffix(".html").write_bytes(b"<a>damaged</a>")
        result = owner.tick()
        assert result["exact_intent"]["state"] == "exact_intent_invalid"
        assert result["probe"] is None and not index.calls


def test_interrupted_exact_sample_does_not_repeat_on_owner_restart(owner_config, tmp_path):
    index = Index()
    path = packet(tmp_path)
    with closing(lane(tmp_path, owner_config, index)) as owner:
        with closing(owner._archive()) as reviewed:
            owner.exact_intent = path
            assert owner._screen_exact_intent(reviewed)["enqueued"] == 2
        with owner.db:
            owner.db.execute("""INSERT INTO attempts(year,host,step,provider,url,started,state)
                VALUES(1996,'new.com',0,'ia',?,0,'started')""", (URL,))
    with closing(lane(tmp_path, owner_config, index)) as restarted:
        restarted.exact_intent = path
        stopped = restarted.tick()
        assert stopped["probe"] == {"state": "exact_attempt_outcome_unknown", "requests": 0}
        assert not index.calls
        assert restarted.tick()["probe"]["state"] == "exact_path_mismatch" and index.calls == [1997]
