import gzip
from http.client import IncompleteRead
from io import BytesIO
import json

import pytest

from creeperman.cdx import Collector
from creeperman.cli import main
from creeperman.sources import records


def test_bounded_lookup_rejects_null_capture_but_accepts_resume_trailer():
    from creeperman.cdx import FIELDS, interpret
    from creeperman.core import bit
    target = {"hostname":"www.example.org","target_mask":bit(2000)}
    meta = {"state":"received","http_status":200,"requests":1}
    capture = ["20000101000000","http://www.example.org/","200","text/html","AAA","200"]
    invalid = interpret(target,json.dumps([FIELDS,capture,[None]*6]),meta)
    assert invalid["state"] == "invalid_response" and not invalid["potential_witnesses"] and not invalid["witness_mask"]
    valid = interpret(target,json.dumps([FIELDS,capture,[],["resume-key"]]),meta)
    assert valid["state"] == "potential_witness" and not valid["query_scope_complete"]


def test_classic_cdx_cli_preserves_each_exact_capture(tmp_path):
    path = tmp_path / "captures.cdx.gz"
    with gzip.open(path, "wt", encoding="ascii") as stream:
        stream.write(" CDX N b a m s k r M S V g\n"
                     "org,example)/ 20000101000000 http://www.example.org/ text/html 200 ABC - - 123 20 a.arc.gz\n"
                     "org,example)/ 19990101000000 http://example.org/ text/html 301 XYZ http://www.example.org/ - 45 10 b.arc.gz\n"
                     "bad record\n"
                     "org,example)/ 20010101000000 http://www.example.org/ warc/revisit - ABC - - 90 7 c.warc.gz\n")
    out = tmp_path / "out.jsonl"
    main(["extract", "--input", str(path), "--format", "cdx", "--out", str(out), "--allow-source"])
    rows = [json.loads(line) for line in out.read_bytes().splitlines()]
    assert [(r["hostname"],r["observed_year"]) for r in rows] == [
        ("www.example.org",2000), ("example.org",1999), ("www.example.org",2001)]
    assert [r["capture_class"] for r in rows] == ["html_response","redirect_candidate","revisit_candidate"]
    assert rows[1]["locator"] == "line:3" and rows[1]["redirect"] == "http://www.example.org/"
    assert rows[2]["digest"] == "ABC" and rows[2]["offset"] == "7"
    assert rows[2]["filename"] == "c.warc.gz" and rows[2]["capture_timestamp"] == "20010101000000"
    assert json.loads((tmp_path/"out.jsonl.rejected.jsonl").read_bytes())["record"] == 4
    assert [r for _, r, error in records(out,"observations")] == rows


def test_cdxj_and_nine_column_cdx_preserve_metadata(tmp_path):
    p = tmp_path / "index"
    p.write_text('key 19990101000000 {"original":"http://x.example/","statuscode":"200","mimetype":"text/html","digest":"XYZ"}\n')
    row = list(records(p,"cdxj"))[0][1]
    assert row["capture_status"] == "200" and row["digest"] == "XYZ"
    p.write_text("key 19990101000000 http://x.example/ text/html 200 XYZ - 20 a.arc\n")
    row = list(records(p,"cdx"))[0][1]
    assert row["offset"] == "20" and row["filename"] == "a.arc" and "length" not in row


@pytest.mark.parametrize("chunked", [False, True])
def test_short_http_200_never_completes_annual_query(tmp_path,monkeypatch,chunked):
    from creeperman.annual import run

    class ShortResponse(BytesIO):
        status = 200
        headers = {"Transfer-Encoding":"chunked"} if chunked else {"Content-Length":"20"}

        def read(self, size):
            if chunked:
                raise IncompleteRead(b"0")
            return b"0"

    monkeypatch.setattr(Collector,"reserve",lambda self: True)
    monkeypatch.setattr("urllib.request.OpenerDirector.open",lambda *args,**kwargs: ShortResponse())
    frame = tmp_path / "input"
    frame.write_text(json.dumps({"hostname":"x.example","year":1999,"baseline_mask":0,
                                 "local_qualified_mask":0,"source_locator":"test:1"}))
    args = (frame,tmp_path/"state.sqlite",2,3,"test",True)
    first = run(*args)
    assert first["stop_reason"] == "truncated_response" and first["requests_this_run"] == 1
    repeat = run(*args)
    assert repeat["stop_reason"] == "truncated_response" and repeat["requests_this_run"] == 0
