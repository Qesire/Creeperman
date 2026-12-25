import io
import zipfile
import pytest
from d140_document_support import Documents, source, edition
from test_d140_documents import unpack
from test_source_media import iso_file
from creeperman.d140 import ocr


@pytest.mark.parametrize("kind",["iso9660","archive-zip"])
@pytest.mark.parametrize("fmt",["text","pdf"])
def test_exact_directory_selection_and_receipt(tmp_path,kind,fmt):
    from test_source_pdf import pdf
    raw=pdf() if fmt=="pdf" else b"Read http://www.site.org/ from a carrier"
    ext="pdf" if fmt=="pdf" else "txt"
    other=b"\xaa"*(1024*1024)
    if kind=="iso9660":
        path="/DOCS/ONE."+ext.upper()+";1"
        data=iso_file(tmp_path,[(path,raw),("/LARGE.BIN;1",other)]).read_bytes()
    else:
        path="docs/one."+ext
        buf=io.BytesIO()
        with zipfile.ZipFile(buf,"w") as z:
            z.writestr("other.bin",other)
            z.writestr(path,raw,compress_type=zipfile.ZIP_DEFLATED)
        data=buf.getvalue()
    obj={"format":kind,"bytes":len(data),"path":path}
    f=Documents(tmp_path)
    t=source(fmt,raw,acquisition_qualifiers={"container":obj},etag='"rev1"')
    f.submit(t,contract="member-range-v1",requests_max=36)
    spans=[]
    def get(url,agent,timeout,*,headers=None):
        if url.endswith('/robots.txt'):
            response=io.BytesIO()
            response.status,response.getheaders=404,lambda:()
        else:
            assert headers["If-Match"]=='"rev1"'
            lo,hi=map(int,headers["Range"][6:].split("-"))
            spans.append((lo,hi))
            response=io.BytesIO(data[lo:hi+1])
            response.status=206
            response.getheaders=lambda:(("ETag",'"rev1"'),("Content-Range",f"bytes {lo}-{hi}/{len(data)}"),
                                        ("Content-Length",str(hi-lo+1)))
        return response
    r=f.restart(opener=get).tick()
    assert r["state"]=="complete",r
    assert r["cost"]["bytes"]==sum(hi-lo+1 for lo,hi in spans)<len(data)//8
    expected="www.printed.example" if fmt=="pdf" else "www.site.org"
    assert any(x["record"].get("hostname")==expected for x in unpack(f))
    assert all(not x["record"].get("observed_year") for x in unpack(f))


def test_invalid_iso_member_is_blocked_through_the_worker(tmp_path):
    raw = b"Read http://www.site.org/ from a carrier"
    path = "/DOCS/ONE.TXT;1"
    data = bytearray(iso_file(tmp_path, [(path, raw)]).read_bytes())
    data[16 * 2048 + 1:16 * 2048 + 6] = b"BAD!!"
    obj = {"format": "iso9660", "bytes": len(data), "path": path}
    f = Documents(tmp_path)
    t = source("text", raw, acquisition_qualifiers={"container": obj}, etag='"rev1"')
    f.submit(t, contract="member-range-v1", requests_max=36)
    calls = []

    def get(url, agent, timeout, *, headers=None):
        calls.append(url)
        if url.endswith('/robots.txt'):
            response = io.BytesIO()
            response.status, response.getheaders = 404, lambda: ()
        else:
            lo, hi = map(int, headers["Range"][6:].split("-"))
            response = io.BytesIO(data[lo:hi + 1])
            response.status = 206
            response.getheaders = lambda: (("ETag", '"rev1"'),
                ("Content-Range", f"bytes {lo}-{hi}/{len(data)}"),
                ("Content-Length", str(hi - lo + 1)))
        return response

    result = f.restart(opener=get).tick()
    assert result["state"] == "blocked" and result["reason"] == "invalid_input_MediaError"
    assert len(calls) == 2
    assert f.restart(opener=get).tick()["state"] == "waiting"
    assert len(calls) == 2


def test_publication_pdf_is_never_a_network_task(tmp_path):
    with pytest.raises(ValueError):
        Documents(tmp_path).submit(source("pdf", b"%PDF-1.7"))


@pytest.mark.parametrize("path",["../invalid.txt","foo.exe","foo.pdf","/absolute.txt","bad\\x.txt"])
def test_reject_non_text_or_unsafe_paths(tmp_path,path):
    f=Documents(tmp_path)
    t=source("text",b"AB",acquisition_qualifiers={"container":{"format":"archive-zip","bytes":10000,
              "path":path}},etag='"v1"')
    with pytest.raises(ValueError):
        f.submit(t,contract="member-range-v1")


def test_ocr_repair_is_only_a_lead(tmp_path):
    raw=b"News www . example . org and www . sample . invalid\n"+b" "*2100
    t,meta=edition(tmp_path,raw)
    f=Documents(tmp_path)
    f.submit(t)
    result=f.collect(meta,raw)
    assert result["state"]=="complete",result
    candidates=[x["record"] for x in unpack(f) if x["record"]["ocr"].get("repair")]
    assert len(candidates)==1
    v=candidates[0]
    assert v["hostname"]=="www.example.org" and v["original_url"] is None
    assert v["publication_year"]==1999 and v["publication_date"]==t["edition"]["date"]
    assert v["observed_year"] is None and not v["year_evidence_for_target"]
    assert raw.startswith(v["ocr"]["raw_token"].encode(),v["ocr"]["byte_offset"])


def test_indirect_null_pdf_annotations_are_blocked_without_worker_exit(tmp_path):
    from pypdf import PdfReader, PdfWriter
    from pypdf.generic import NameObject, NullObject
    from test_source_pdf import pdf

    writer = PdfWriter(clone_from=PdfReader(io.BytesIO(pdf())))
    writer.pages[0][NameObject("/Annots")] = writer._add_object(NullObject())
    stream = io.BytesIO()
    writer.write(stream)
    raw = stream.getvalue()
    path = "/DOCS/ONE.PDF;1"
    data = iso_file(tmp_path, [(path, raw), ("/LARGE.BIN;1", b"\xaa" * (1024 * 1024))]).read_bytes()
    obj = {"format": "iso9660", "bytes": len(data), "path": path}
    f = Documents(tmp_path)
    task = source("pdf", raw, acquisition_qualifiers={"container": obj}, etag='"rev1"')
    f.submit(task, contract="member-range-v1", requests_max=36)
    calls = []

    def get(url, agent, timeout, *, headers=None):
        calls.append(url)
        if url.endswith('/robots.txt'):
            response = io.BytesIO()
            response.status, response.getheaders = 404, lambda: ()
        else:
            lo, hi = map(int, headers["Range"][6:].split("-"))
            response = io.BytesIO(data[lo:hi + 1])
            response.status = 206
            response.getheaders = lambda: (("ETag", '"rev1"'),
                ("Content-Range", f"bytes {lo}-{hi}/{len(data)}"),
                ("Content-Length", str(hi - lo + 1)))
        return response

    result = f.restart(opener=get).tick()
    assert result["state"] == "blocked" and result["reason"] == "invalid_input_AttributeError"
    assert f.restart(opener=get).tick()["state"] == "waiting"
    assert not unpack(f)
