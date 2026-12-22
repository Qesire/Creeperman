"""Synthetic release replay and attack-resistant selection for the Consultants directory."""
from copy import deepcopy
from dataclasses import replace
import io
import json
import tarfile
from types import SimpleNamespace

import pytest

from creeperman.d140 import consultants_directory as cd
from creeperman.d140.common import fingerprint, wire


def page(ed, field=b"http://firm.com/ls"):
    head = [
        b"  Linux Consultants HOWTO",
        b"  Staff",
        b"  " + ed.dateline.encode(),
        b"",
        b"  This document contains a listing of companies providing commercial",
        b"  Linux related support.",
        b"  For an example see http://example.org/ in the manual.",
        b"     URL:",
        b"        http://template.org/",
    ]
    if ed.company:
        body = [
            b"  This document is also completely indexed, databased and searchable at",
            b"  the LinuxPorts website.",
            b"  1.  Consultant Listings",
            b"  1.1.  Consultant ID: Country, Example Firm",
            b"     Consulting Specialties:",
            b"        See http://ordinary.org/",
            b"     Company URL:",
            b"        " + field,
            b"     Primary Contact:",
            b"        private-contact",
        ]
    else:
        body = [
            b"  The Linux Consultants HOWTO is supported by Red Hat Software.  This",
            b"  2.  Copyright Information",
            b"  3.1.  Example Firm",
            b"     EMail:",
            b"        private-contact",
            b"     URL:",
            b"        " + field,
            b"     Contact:",
            b"        private-contact",
            b"     Type of support:",
            b"        See http://ordinary.org/",
            b"     Last modified:",
            b"        1996-03-24",
        ]
    return b"\n".join(head + body) + b"\n"


def release(monkeypatch, tmp_path, index=0, field=b"http://firm.com/ls"):
    ed = cd.EDITIONS[index]
    raw = page(ed, field)
    path = tmp_path / "carrier-2001.tgz"
    with tarfile.open(path, mode="w:gz") as archive:
        item = tarfile.TarInfo(cd.MEMBER)
        item.size = len(raw)
        item.mtime = 978307200
        archive.addfile(item, io.BytesIO(raw))
    tgz = path.read_bytes()
    metadata = wire(dict(url=ed.url, resolved_url=ed.resolved, sha256=cd._sha(tgz), length=len(tgz),
                         modified="Sat, 1 Jan 2000 00:00:00 GMT"))
    ed = replace(ed, size=len(tgz), sha256=cd._sha(tgz), retained=cd._sha(metadata),
                 offset=512, length=len(raw), member=cd._sha(raw))
    rows = list(cd._fields(raw, ed))
    ed = replace(ed, fields=fingerprint(sorted(map(fingerprint, rows))))
    monkeypatch.setattr(cd, "EDITIONS", (ed,))
    context = SimpleNamespace(binding={"id": "a" * 64}, rule_version="synthetic-v1", policy_sha256="b" * 64,
                              tlds={"com", "org"}, historical_tlds={})
    task = dict(source_id="directory-test", source_url=ed.url, origin_family="consultants-directory",
                format="tar", input=dict(sha256=ed.sha256, bytes=ed.size))
    kwargs = dict(receipt=cd.receipt(metadata), task=task, reviewer="machine:creeperman.d140/" + cd.VERSION,
                  context=context, location="sha256:" + ed.sha256)
    return path, metadata, ed, kwargs


@pytest.mark.parametrize("index", [0, 1, 2])
def test_only_listed_url_has_directory_year_not_software_or_member_dates(tmp_path, monkeypatch, index):
    path, metadata, ed, kwargs = release(monkeypatch, tmp_path, index)
    proof, cert = cd.extract(path, metadata)
    assert b"private-contact" not in wire(proof)
    assert "http" not in kwargs["receipt"]
    [row] = cd.decisions(proof, cert, **kwargs)
    assert (row["hostname"], row["year"]) == ("firm.com", int(ed.date[:4]))
    assert row["original_url"] == "http://firm.com/ls"
    assert row["evidence_type"] == "historical_directory"
    assert row["initial_observation"]["year_evidence_for_target"] is False
    assert row["evidence"]["year_evidence_for_target"] is True
    witness = row["evidence"]["witness"]
    assert witness["label"] == ("Company URL:" if ed.company else "URL:")
    assert witness["entry"] == ("1.1" if ed.company else "3.1")
    assert witness["member"] == cd.MEMBER and witness["member_sha256"] == ed.member
    assert witness["date_line"] == 3 and witness["date_text"] == ed.dateline
    assert page(ed)[witness["byte_offset"]:].startswith(b"http://firm.com/ls\n")
    with pytest.raises(ValueError):
        cd.extract(path, metadata, wanted=[("ordinary.org", int(ed.date[:4]))])
    with pytest.raises(ValueError):
        cd.extract(path, metadata, wanted=[("www.firm.com", int(ed.date[:4]))])


@pytest.mark.parametrize("field", [
    b"mailto:staff@firm.com", b"ftp://ftp.firm.com", b"www.firm.com", b"http://http://www.firm.com",
    b"http://invalid", b"http://fake.com@firm.com/", b"mailto:staff http://firm.com",
    b"See http://firm.com for information", b"http://Comming Soon", b"http://", b"",
])
def test_no_guessed_site_or_scheme(field):
    ed = cd.EDITIONS[-1]
    assert not list(cd._fields(page(ed, field), ed))


def test_earlier_distinct_sites_and_exact_offsets(tmp_path, monkeypatch):
    value = b"http://firm.com/shop, https://WWW.Other.org:443/help"
    path, metadata, ed, kwargs = release(monkeypatch, tmp_path, field=value)
    [first, second] = cd.inspect(path, metadata)
    assert first["hostname"] == "firm.com" and second["hostname"] == "www.other.org"
    addr = b"https://WWW.Other.org:443/help"
    assert page(ed, value)[second["byte_offset"]:].startswith(addr)
    assert second["field_sha256"] == cd._sha(addr)
    [decision] = cd.decisions(*cd.extract(path, metadata, wanted=[("www.other.org", 1998)]), **kwargs)
    assert decision["original_url"] == addr.decode()


def test_date_and_publisher_require_the_original_heading_and_preface():
    ed = cd.EDITIONS[-1]
    for old, new in [(ed.dateline.encode(), b"v9.46, 12 September 1998"),
                     (b"indexed, databased", b"not a database"),
                     (b"Linux Consultants HOWTO", b"Online forum")]:
        with pytest.raises(ValueError):
            list(cd._fields(page(ed).replace(old, new), ed))
    for old, new in [(b"Consultant ID:", b"Guest:"),
                     (b"Company URL:", b"URL:"),
                     (b"Primary Contact:", b"Different field:"),
                     (b"Company URL:", b"Company URL:\n     Company URL:")]:
        assert not list(cd._fields(page(ed).replace(old, new), ed))


def test_pinned_original_member_digest_extent_and_transfer_record(tmp_path, monkeypatch):
    path, metadata, ed, kwargs = release(monkeypatch, tmp_path)
    with pytest.raises(ValueError):
        cd.receipt(wire(dict(json.loads(metadata), modified="another day")))
    for key, value in [("http", 200), ("resolved_url", "https://other.example/"), ("bytes", ed.size + 1),
                       ("sha256", "0" * 64), ("retained_sha256", "1" * 64)]:
        with pytest.raises(ValueError):
            cd.validate_receipt(dict(kwargs["receipt"], **{key: value}))
    for changes in (dict(offset=0), dict(length=1), dict(member="2" * 64), dict(fields="3" * 64)):
        monkeypatch.setattr(cd, "EDITIONS", (replace(ed, **changes),))
        with pytest.raises(ValueError):
            cd.extract(path, metadata)
    monkeypatch.setattr(cd, "EDITIONS", (ed,))
    path.write_bytes(path.read_bytes()[:-1] + b"x")
    with pytest.raises(ValueError):
        cd.extract(path, metadata)


@pytest.mark.parametrize("key,value", [
    ("hostname", "other.org"), ("year", 1997), ("date_line", 2), ("byte_offset", 7),
    ("member", "Consultants-HOWTO"), ("original_url", "http://firm.com/other"),
])
def test_resigning_selection_does_not_authorize_a_modified_field(tmp_path, monkeypatch, key, value):
    path, metadata, ed, kwargs = release(monkeypatch, tmp_path)
    proof, cert = cd.extract(path, metadata)
    forged = deepcopy(proof)
    forged["rows"][0][key] = value
    for fields in [cert["fields"], [fingerprint(forged["rows"][0])]]:
        with pytest.raises(ValueError):
            list(cd.decisions(forged, dict(cert, fields=fields, selection=fingerprint(forged)), **kwargs))


def test_duplicate_entry_task_switch_and_suffix_policy(tmp_path, monkeypatch):
    path, metadata, ed, kwargs = release(monkeypatch, tmp_path, field=b"http://firm.com, http://firm.nt")
    proof, cert = cd.extract(path, metadata)
    assert len(proof["rows"]) == 2
    assert [r["hostname"] for r in cd.decisions(proof, cert, **kwargs)] == ["firm.com"]
    duplicate = dict(proof, rows=[proof["rows"][0]] * 2)
    with pytest.raises(ValueError):
        list(cd.decisions(duplicate, dict(cert, selection=fingerprint(duplicate)), **kwargs))
    with pytest.raises(ValueError):
        list(cd.decisions(proof, cert, **dict(kwargs, location="sha256:" + "f" * 64)))
    with pytest.raises(ValueError):
        list(cd.decisions(proof, cert, **dict(kwargs, task=dict(kwargs["task"], format="text"))))


def test_registered_profile_rechecks_baseline_prior_and_authority_before_single_writer(tmp_path, monkeypatch):
    pytest.importorskip("zstandard")
    from creeperman.d140 import custodian_awards as ca
    from test_d140_custodian_awards import drain, enqueue
    from test_d140_local import current, start

    urls = b"http://firm.com, http://same.org, http://firm.com/about, http://prior.com"
    path, metadata, ed, kwargs = release(monkeypatch, tmp_path, index=2, field=urls)
    _, cfg, box = start(tmp_path, cold=False, records=5, prior=[("prior.com", 1999)])
    proof, cert = cd.extract(path, metadata)
    options = dict(profile="consultants", original=proof, certificate=cert,
                   reviewer=kwargs["reviewer"], receipt=kwargs["receipt"])
    plan = ca.propose(box, cfg, **options)
    assert ca.propose(box, cfg, **options) == plan
    result = ca.preview(box, cfg, plan)
    assert (result["qualified"], result["baseline"], result["current_a"], result["prospective_keys"]) == (3, 1, 1, 1)
    with pytest.raises(ValueError):
        enqueue(box, cfg, plan, kwargs["receipt"], certificate=dict(cert, fields=[]))
    with pytest.raises(ValueError):
        ca.propose(box, cfg, **dict(options, receipt=dict(kwargs["receipt"], http=200)))
    assert enqueue(box, cfg, plan, kwargs["receipt"], certificate=cert)["state"] == "queued"
    assert set(current(box.root)) == {("prior.com", 1999)}
    assert drain(box, cfg)["net"] == 1
    record = current(box.root)["firm.com", 1999]
    assert record["custodian_review"]["profile"] == "consultants"
    assert record["evidence"]["witness"]["member_sha256"] == ed.member
    assert record["verification_receipt"] == kwargs["receipt"]
    assert ca.preview(box, cfg, plan)["prospective_keys"] == 0
    assert enqueue(box, cfg, plan, kwargs["receipt"], certificate=cert)["state"] == "settled"
    assert not drain(box, cfg)
