"""Volume and line-bound directory review. All fixtures are local and synthetic."""
from copy import deepcopy
from dataclasses import replace
import gzip
import hashlib
import io
import json
import tarfile
from types import SimpleNamespace

import pytest

from creeperman.d140 import published_directories as pd
from creeperman.d140.common import fingerprint, wire


def _gzip_tar(files):
    stream = io.BytesIO()
    with tarfile.open(fileobj=stream, mode="w:gz") as arc:
        for name, data in files.items():
            m = tarfile.TarInfo(name)
            m.size, m.mtime = len(data), 978307200
            arc.addfile(m, io.BytesIO(data))
    return stream.getvalue()


def _ar(name, data):
    head = f"{name:<16}{978307200:<12}{0:<6}{0:<6}{100644:<8}{len(data):<10}\x60\n".encode()
    assert len(head) == 60
    return head + data + b"\n" * (len(data) % 2)


def _iana():
    return (b"<title>IANA | Example</title>\n"
            b"Record created - 21-July-97\nRecord last updated - 11-March-99\n"
            b'<a href="http://thirdparty.com/">other reference</a>\n'
            b'URL for registration services</u>:</b>&nbsp;<a href="http://service.org/">http://service.org/</a>\n'
            b'Page Updated 18-June-00<br>\n')


def _web(links):
    return (b'<a href="http://before.com/">Navigation</a>\n<!-- START-OF-LIST -->\n'
            b'<p><a href="http://body.com/">Ordinary prose</a></p>\n'
            + b"".join(b'<dt><a href="' + addr + b'">Listed site</a>\n' for addr in links)
            + b'<!-- END-OF-LIST -->\n<dt><a href="http://after.com/">Footer</a>\n')


def _deb(ed, links):
    control = f"Package: {ed.series}\nVersion: {ed.version}\n".encode()
    if ed.series == "bookmarks":
        log = (f"bookmarks ({ed.version}) unstable; urgency=low\n\n"
               " -- Test <test@example.org>  Thu,  7 Oct 1999 13:17:26 +0200\n\n"
               "bookmarks (0.1) unstable\n -- Test <test@example.org>  Thu, 15 Oct 1998 23:39:13 +0200\n").encode()
        entries = {"./usr/share/doc/bookmarks/changelog.gz": gzip.compress(log),
                   "./usr/share/bookmarks/index.html": b"<title>The Debian bookmark collection</title>",
                   "./usr/share/bookmarks/topic/links.html": _web(links),
                   "./usr/share/bookmarks/lynx_bookmarks.html": b'<dt><a href="http://copy.com/">derived</a>'}
    else:
        entries = {"./usr/share/doc/doc-iana/root-whois/aa.htm": _iana()}
    package = (b"!<arch>\n" + _ar("debian-binary", b"2.0\n") +
               _ar("control.tar.gz", _gzip_tar({"./control": control})) + _ar("data.tar.gz", _gzip_tar(entries)))
    md5 = hashlib.md5(package, usedforsecurity=False).hexdigest()
    index = gzip.compress(control + (f"Size: {len(package)}\nMD5sum: {md5}\n"
                                    f"Filename: {ed.url.removeprefix(pd.DEBIAN)}\n").encode())
    record = dict(url=ed.url, final=ed.url, sha256=pd._sha(package), size=len(package), md5=md5,
                  index_url=ed.inventory_url, index_sha256=pd._sha(index), title=ed.series, version=ed.version)
    return package, index, wire(record)


def _disc(*, disagreement=False, split=False):
    pycdlib = pytest.importorskip("pycdlib")
    image = pycdlib.PyCdlib()
    image.new()
    image.add_directory(iso_path="/WWWYP")
    title = pd.RIDER_TITLE.encode()
    chapter = (b'<p><A HREF="http://article.com">http://article.com</A></p>\n'
               b'<CENTER><FONT SIZE="4" COLOR="#FF0000"><B>Site</B><A ID="I33" NAME="I33"></A>'
               b'</FONT></CENTER>\n<BR>\n<P ALIGN="CENTER">\n</P>\n'
               b'<CENTER><A HREF="http://firm.com/">http://firm.com/</A></CENTER>\n')
    if split:
        chapter = chapter.replace(b'firm.com/">http://firm.com/</A>', b'firm.com/">http://firm.co</A><B>m/</B>')
    readme = b"Welcome to the online portion of " + title + b".\n"
    if disagreement:
        readme = readme.replace(b"1997", b"1996")
    files = {"/README.TXT;1": readme,
             "/WWWYP/WELCOME.HTM;1": b"<html>\n<head>\n<TITLE>" + title + b"</TITLE>\n",
             "/WWWYP/BOOKS.HTM;1": chapter}
    for name, data in files.items():
        image.add_fp(io.BytesIO(data), len(data), iso_path=name)
    out = io.BytesIO()
    image.write_fp(out)
    image.close()
    return out.getvalue()


def _packet(tmp_path, monkeypatch, index, *, links=(b"http://listing.com/?a=1&amp;b=2",)):
    ed = pd.EDITIONS[index]
    if ed.series == "WWWYP":
        data = _disc()
        sha1 = hashlib.sha1(data, usedforsecurity=False).hexdigest()
        inv = wire(dict(metadata=dict(identifier="WWWYP", date="1997"),
                        files=[dict(name="WWWYP.iso", source="original", size=str(len(data)), sha1=sha1)]))
        meta = wire(dict(url=ed.url, sha256=pd._sha(data), start=0, end=len(data) - 1, carrier_bytes=len(data),
                         bytes=len(data), carrier_sha1=sha1))
    else:
        data, inv, meta = _deb(ed, links)
    p = tmp_path / "retained-2001"
    p.write_bytes(data)
    ed = replace(ed, size=len(data), sha256=pd._sha(data), retained=pd._sha(meta), inventory_sha256=pd._sha(inv))
    monkeypatch.setattr(pd, "EDITIONS", (ed,))
    rows = pd.inspect(p, meta, inventory=inv)
    ed = replace(ed, fields=fingerprint(sorted(map(fingerprint, rows))))
    monkeypatch.setattr(pd, "EDITIONS", (ed,))
    task = dict(source_id="test-directory", source_url=ed.url, origin_family="published-directories",
                format="archive", input=dict(sha256=ed.sha256, bytes=ed.size))
    context = SimpleNamespace(binding={"id": "a" * 64}, policy_sha256="b" * 64, rule_version="synthetic-v1",
                              tlds={"com", "org"}, historical_tlds={})
    kwargs = dict(task=task, context=context, reviewer="machine:creeperman.d140/" + pd.VERSION,
                  receipt=pd.receipt(meta), location="sha256:" + ed.sha256)
    return p, inv, meta, kwargs


@pytest.mark.parametrize("index,host,year", [
    (0, "listing.com", 1999), (1, "listing.com", 1999), (2, "listing.com", 1999),
    (3, "service.org", 2000), (4, "firm.com", 1997),
])
def test_only_qualified_website_and_its_edition_year(tmp_path, monkeypatch, index, host, year):
    path, inventory, meta, opts = _packet(tmp_path, monkeypatch, index)
    proof, cert = pd.extract(path, meta, inventory=inventory, wanted=[(host, year)])
    [decision] = pd.decisions(proof, cert, **opts)
    assert decision["evidence_type"] == "historical_directory"
    assert (decision["hostname"], decision["year"]) == (host, year)
    assert decision["initial_observation"]["year_evidence_for_target"] is False
    assert decision["evidence"]["year_evidence_for_target"] is True
    row = decision["evidence"]["witness"]
    assert row["member_sha256"] and row["inventory_sha256"] == pd._sha(inventory)
    assert row["field_sha256"] == pd._sha(row["raw_reference"].encode())
    assert "http" not in decision["verification_receipt"]
    if index == 3:
        assert row["date_text"] == "Page Updated 18-June-00"
    elif index == 4:
        assert row["heading_id"] == "I33"
        index = row["member_data_offset"] + row["byte_offset"]
        assert path.read_bytes()[index:].startswith(b"http://firm.com/")
    else:
        assert row["date"] == "1999-10-07"
        assert row["original_url"] == "http://listing.com/?a=1&b=2"
        assert row["raw_reference"] == "http://listing.com/?a=1&amp;b=2"
    with pytest.raises(ValueError):
        pd.extract(path, meta, inventory=inventory, wanted=[("body.com", year)])
    with pytest.raises(ValueError):
        pd.extract(path, meta, inventory=inventory, wanted=[(host, 2001)])


@pytest.mark.parametrize("old,new", [
    (b"18-June-00", b"31-June-00"),
    (b"18-June-00", b"18-June-03"),
    (b"Page Updated", b"Record created"),
    (b"URL for registration services", b"Administrative contact"),
    (b">http://service.org/", b">http://elsewhere.org/"),
    (b"IANA |", b"Unrelated |"),
    (b"Page Updated 18-June-00", b"Page Updated 18-June-00<br>Page Updated 20-June-00"),
])
def test_iana_never_dates_a_site_from_registration_or_another_link(old, new):
    name = "usr/share/doc/doc-iana/root-whois/aa.htm"
    page = _iana().replace(old, new)
    binding = dict(member=name, member_sha256=pd._sha(page))
    assert not list(pd._iana({name: (page, binding)}))


def test_only_numbered_card_with_matching_publication_and_visible_target():
    assert not list(pd._yellow(_disc(split=True)))
    with pytest.raises(ValueError):
        list(pd._yellow(_disc(disagreement=True)))


def test_bookmark_date_must_belong_to_this_version_and_only_the_editorial_list(tmp_path, monkeypatch):
    path, inventory, meta, opts = _packet(tmp_path, monkeypatch, 1)
    ed = pd.EDITIONS[0]
    members = pd._deb(path.read_bytes(), ed)
    with pytest.raises(ValueError):
        list(pd._bookmarks(members, replace(ed, version="wrong")))
    key = "usr/share/bookmarks/topic/links.html"
    body, attrs = members[key]
    members[key] = (body.replace(b"START-OF-LIST", b"UNKNOWN"), attrs)
    assert not list(pd._bookmarks(members, ed))


@pytest.mark.parametrize("index", [1, 3, 4])
def test_volume_and_inventory_and_public_transfer_metadata_are_pinned(tmp_path, monkeypatch, index):
    path, inventory, meta, opts = _packet(tmp_path, monkeypatch, index)
    with pytest.raises(ValueError):
        pd.extract(path, meta, inventory=inventory + b" ")
    with pytest.raises(ValueError):
        pd.extract(path, wire(dict(json.loads(meta), status=200)), inventory=inventory)
    with pytest.raises(ValueError):
        pd.validate_receipt(dict(opts["receipt"], http=200))
    path.write_bytes(path.read_bytes()[:-1] + b"x")
    with pytest.raises(ValueError):
        pd.extract(path, meta, inventory=inventory)


def test_snapshot_mismatch_and_rehash_do_not_authorize_other_websites(tmp_path, monkeypatch):
    path, inventory, meta, opts = _packet(tmp_path, monkeypatch, 3)
    proof, cert = pd.extract(path, meta, inventory=inventory)
    for name, value in (("year", 1997), ("hostname", "other.com"), ("original_url", "http://other.com/"),
                        ("member", "different"), ("byte_offset", 0), ("date_text", "Record created")):
        forged = deepcopy(proof)
        forged["rows"][0][name] = value
        for fields in [cert["fields"], [fingerprint(forged["rows"][0])]]:
            changed = dict(cert, fields=fields, selection=fingerprint(forged))
            with pytest.raises(ValueError):
                list(pd.decisions(forged, changed, **opts))
    with pytest.raises(ValueError):
        list(pd.decisions(proof, cert, **dict(opts, task=dict(opts["task"], format="text"))))
    with pytest.raises(ValueError):
        list(pd.decisions(proof, cert, **dict(opts, location="sha256:" + "f" * 64)))


def test_single_writer_prior_baseline_certificate_and_retry(tmp_path, monkeypatch):
    pytest.importorskip("zstandard")
    from creeperman.d140 import custodian_awards as ca
    from test_d140_custodian_awards import drain, enqueue
    from test_d140_local import current, start

    links = (b"http://same.org/", b"http://listed.com/", b"http://prior.com/",
             b"http://listed.com/about", b"http://invalid.wrongtld/")
    path, inv, meta, opts = _packet(tmp_path, monkeypatch, 1, links=links)
    _, cfg, box = start(tmp_path, prior=[("prior.com", 1999)], cold=False, records=8)
    proof, cert = pd.extract(path, meta, inventory=inv)
    receipt = opts["receipt"]
    options = dict(profile="published-directories", original=proof, receipt=receipt,
                   reviewer=opts["reviewer"], certificate=cert)
    plan = ca.propose(box, cfg, **options)
    preview = ca.preview(box, cfg, plan)
    assert (preview["qualified"], preview["baseline"], preview["current_a"], preview["prospective_keys"]) == (3, 1, 1, 1)
    with pytest.raises(ValueError):
        ca.propose(box, cfg, **dict(options, wanted=[("invalid.wrongtld", 1999)]))
    with pytest.raises(ValueError):
        enqueue(box, cfg, plan, receipt, certificate=dict(cert, fields=[]))
    assert enqueue(box, cfg, plan, receipt, certificate=cert)["state"] == "queued"
    assert set(current(box.root)) == {("prior.com", 1999)}
    assert drain(box, cfg)["net"] == 1
    row = current(box.root)["listed.com", 1999]
    assert row["custodian_review"]["profile"] == "published-directories"
    assert row["verification_receipt"] == receipt
    assert ca.preview(box, cfg, plan)["prospective_keys"] == 0
    assert enqueue(box, cfg, plan, receipt, certificate=cert)["state"] == "settled"
    assert not drain(box, cfg)
