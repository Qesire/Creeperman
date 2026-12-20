import gzip
import io
import pytest
from d140_document_support import Documents, source
from test_d140_documents import unpack
from creeperman.d140.captures import approved


@pytest.mark.parametrize("fmt", ["arc", "warc"])
@pytest.mark.parametrize("compressed", [True,False])
def test_capture_headers_include_non_html_and_errors(tmp_path,fmt,compressed):
    pytest.importorskip("warcio")
    if fmt == "arc":
        body=b"HTTP/1.0 404 Not Found\r\nContent-Type: text/plain\r\n\r\nx"
        data=[f"http://www.example.org/{d} 192.0.2.1 {d} text/plain {len(body)}\n".encode()+body+b"\n"
              for d in ("19961126000000","1996")]
        raw=b"".join(gzip.compress(a,mtime=0) if compressed else a for a in data)
    else:
        from warcio.statusandheaders import StatusAndHeaders
        from warcio.warcwriter import WARCWriter
        file=io.BytesIO()
        w=WARCWriter(file,gzip=compressed)
        for val in ["1996-11-26T00:00:00Z","2000-12-10T00:00:00Z"]:
            h=StatusAndHeaders("404 Not Found",[("Content-Type","text/plain")],protocol="HTTP/1.1")
            w.write_record(w.create_warc_record("http://www.example.org/","response",payload=io.BytesIO(b"abc"),
                http_headers=h,warc_headers_dict={"WARC-Date":val}))
        raw=file.getvalue()
    f=Documents(tmp_path)
    f.retain(raw)
    f.submit(source(fmt,raw),online=False)
    result=f.worker.tick()
    assert result["state"]=="complete",result
    a,b=[x["record"] for x in unpack(f)]
    assert a["capture_status"]=="404" and a["observed_year"]==1996
    assert b["observed_year"]==(None if fmt=="arc" else 2000)
    assert a["archive_position"]["offset"]==0
    assert b["archive_position"]["offset"]>0
    assert a["mime"]=="text/plain"
    if fmt=="arc":
        assert a["time_envelope"]["record_id"] is None
        assert b["capture_timestamp"]=="1996"


def test_no_unapproved_network_archive(tmp_path):
    with pytest.raises(ValueError,match="independent archive"):
        Documents(tmp_path).submit(source("warc",b"test"))


def test_object_specific_archive_checks():
    task = {"provenance": {"candidate_id": "a"*64}, "object_identity": "b"*64,
            "source_url": "https://example.org/one.arc.gz"}
    entry = dict(url=task["source_url"], object_identity=task["object_identity"],
                 collection="independent", reviewer="fixture", independent=True, index_matches=0,
                 checked_captures=50, checked_host_years=20, baseline_new_keys=10, min_new_per_mille=500,
                 first_year=1996, last_year=1999, index_receipt_sha256="1"*64,
                 collection_receipt_sha256="2"*64, baseline_receipt_sha256="3"*64)
    approved(task, {"a"*64: entry})
    for invalid in (dict(index_matches=1), dict(last_year=2004), dict(baseline_new_keys=9),
                    dict(object_identity="0"*64), dict(independent=False)):
        with pytest.raises(ValueError):
            approved(task, {"a"*64: {**entry, **invalid}})
