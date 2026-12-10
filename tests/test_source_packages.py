"""Isolated format fixtures: none are measured sources or production EED."""
from contextlib import contextmanager
from datetime import date, datetime, timezone
import csv
import gzip
import io
import tarfile
from types import SimpleNamespace

import pytest

from creeperman import source_packages as packages


def task(fmt="archive-tar", **extra):
    return {"format": fmt, "origin_family": "synthetic-fixture",
            "source_url": "https://source.example.org/fixture-auk.tar.gz", **extra}


def archive(tmp_path, members, *, compressed=True):
    path = tmp_path / ("fixture.tar.gz" if compressed else "fixture.tar")
    with tarfile.open(path, "w:gz" if compressed else "w") as output:
        for name, data in members:
            member = tarfile.TarInfo(name)
            if isinstance(data, tarfile.TarInfo):
                member = data
                data = b""
            member.size = len(data)
            output.addfile(member, io.BytesIO(data))
    return path


def parquet_bytes(columns, row_group_size=2):
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    output = io.BytesIO()
    pq.write_table(pa.table(columns), output, row_group_size=row_group_size)
    return output.getvalue()


def test_parquet_projects_payload_columns_and_preserves_native_days(tmp_path, monkeypatch):
    pq = pytest.importorskip("pyarrow.parquet")
    raw = parquet_bytes({"crawl_date": ["19990102", "20010203040506", "2015-01-02"],
                         "domain": ["example.org"] * 3,
                         "url": ["http://www.example.org/", "https://example.org/", "http://later.example.org/"],
                         "mime_type_web_server": ["text/html"] * 3,
                         "mime_type_tika": ["text/html"] * 3,
                         "content": ["large payload " * 10000] * 3})
    path = tmp_path / "claims-1996.parquet"
    path.write_bytes(raw)
    calls = []
    original = pq.ParquetFile.iter_batches

    def batches(self, *args, **kwargs):
        calls.append(kwargs)
        assert "content" not in kwargs["columns"] and "domain" not in kwargs["columns"]
        assert kwargs["batch_size"] == packages.BATCH_ROWS
        yield from original(self, *args, **kwargs)

    monkeypatch.setattr(pq.ParquetFile, "iter_batches", batches)
    rows = list(packages.records(path, task("archive-parquet")))
    assert len(calls) == 2 and len(rows) == 3
    assert [r[1]["hostname"] for r in rows] == ["www.example.org", "example.org", "later.example.org"]
    assert [r[1]["observed_year"] for r in rows] == [1999, 2001, 2015]
    assert [r[1]["date_precision"] for r in rows] == ["day", "second", "day"]
    assert rows[0][1]["crawl_date"] == "19990102"
    assert "capture_timestamp" not in rows[0][1] and "capture_status" not in rows[0][1]
    assert rows[0][1]["field_provenance"]["original_url"] == "url"
    assert rows[2][1]["locator"] == "file:row-group:1:row:1"


def test_tar_uses_one_parquet_scratch_member_and_releases_reservation(tmp_path):
    raw = parquet_bytes({"crawl_date": ["19991231"], "url": ["http://example.org/"],
                         "content": ["unchanged text"]})
    path = archive(tmp_path, [("pages/part-001.parquet", raw), ("pages/part-002.parquet", raw)])
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    events = []

    @contextmanager
    def reserve(size):
        assert not list(scratch.iterdir())
        events.append(("reserve", size))

        class Lease:
            def consume(self, written):
                events.append(("consume", written))

        try:
            yield Lease()
        finally:
            assert not list(scratch.iterdir())
            events.append(("release", size))

    iterator = packages.records(path, task(), temp_dir=scratch, workspace_reserve=reserve)
    first = next(iterator)
    assert first[1]["member_name"] == "pages/part-001.parquet"
    assert first[1]["member_data_offset"] == 512 and first[1]["member_bytes"] == len(raw)
    assert "member_sha256" not in first[1]  # Outer original + byte range already binds the member.
    assert len(list(scratch.iterdir())) == 1
    rest = list(iterator)
    assert rest[0][1]["member_ordinal"] == 2
    assert not list(scratch.iterdir())
    assert [name for name, _ in events] == ["reserve", "consume", "release"] * 2


def test_fixed_member_reservation_fits_exact_space_and_reports_only_flushed_bytes(tmp_path, monkeypatch):
    from creeperman import source_storage_space
    raw = parquet_bytes({"crawl_date": ["19991231"], "url": ["http://example.org/"], "content": ["text"]})
    path = archive(tmp_path, [("pages.parquet", raw)])
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    monkeypatch.setattr(packages, "COPY_BYTES", 16)

    def occupied():
        return sum(path.stat().st_size for path in scratch.iterdir())

    monkeypatch.setattr(source_storage_space.shutil, "disk_usage",
                        lambda _: SimpleNamespace(free=len(raw) - occupied()))
    pool = source_storage_space.SpaceReservations(tmp_path / "ledger")

    @contextmanager
    def reserve(size):
        assert size == len(raw)
        with pool.reserve("member", size, kind="workspace") as actual:
            class Lease:
                def consume(self, total):
                    assert occupied() == total  # No buffered bytes falsely release a promise.
                    actual.consume(total)

            yield Lease()

    rows = list(packages.records(path, task(), temp_dir=scratch, workspace_reserve=reserve))
    assert len(rows) == 1 and rows[0][0] == "observation"
    assert pool.snapshot()["reserved_remaining_bytes"] == 0 and occupied() == 0


def test_parquet_failure_removes_scratch_and_releases(tmp_path):
    pytest.importorskip("pyarrow")
    path = archive(tmp_path, [("bad.parquet", b"PAR1not a parquet file")])
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    released = []

    @contextmanager
    def reserve(size):
        try:
            yield None
        finally:
            released.append(size)
            assert not list(scratch.iterdir())

    with pytest.raises(Exception, match="Parquet|parquet"):
        list(packages.records(path, task(), temp_dir=scratch, workspace_reserve=reserve))
    assert released == [len(b"PAR1not a parquet file")]


def test_closing_parser_generator_releases_single_staged_member(tmp_path):
    raw = parquet_bytes({"crawl_date": ["19991231", "20000101"],
                         "url": ["http://example.org/"] * 2, "content": ["text"] * 2})
    path = archive(tmp_path, [("part-001.parquet", raw)])
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    released = []

    @contextmanager
    def reserve(size):
        try:
            yield None
        finally:
            released.append(size)
            assert not list(scratch.iterdir())

    iterator = packages.records(path, task(), temp_dir=scratch, workspace_reserve=reserve)
    assert next(iterator)[0] == "observation"
    iterator.close()
    assert released == [len(raw)]


def test_tar_fulltext_and_gzipped_csv_stream_without_scratch(tmp_path):
    csv_data = ('19990102,example.org,http://www.example.org/,"text, with a comma\n'
                'a multiline document and ""quoted"" words"\n'
                '20150102,late.example.org,https://late.example.org/,late capture\n').encode()
    path = archive(tmp_path, [("1-fulltext.txt", csv_data),
                              ("2-fulltext.txt.gz", gzip.compress(csv_data, mtime=0))])

    def reserve(_):
        pytest.fail("text streaming must not reserve an unpacked member")

    rows = list(packages.records(path, task(), workspace_reserve=reserve))
    assert len(rows) == 4 and all(kind == "observation" for kind, _ in rows)
    assert [r["observed_year"] for _, r in rows] == [1999, 2015, 1999, 2015]
    assert rows[0][1]["hostname"] == "www.example.org"
    assert rows[0][1]["schema_profile"] == "auk-fulltext-v1"
    assert rows[0][1]["locator"] == "tar-member:1:csv-record:1"
    assert all("content" not in record for _, record in rows)


def test_auk_tuple_framing_is_recognized_under_any_text_derivative_name(tmp_path):
    tuple_data = ('(19990102,example.org,http://example.org/,text with "quotes", and commas)\n'
                  '(20010102,www.example.org,http://www.example.org/,)\n').encode()
    path = archive(tmp_path, [("auk/filtered-text/1-example-org.txt", tuple_data),
                              ("auk/all-domains/1-fullurls.txt", b"(example.org,19)\n")])
    rows = list(packages.records(path, task()))
    assert [kind for kind, _ in rows] == ["observation", "observation", "rejection"]
    assert rows[2][1]["reason"] == "archive_derivative_aggregate_only"
    assert [r["observed_year"] for _, r in rows[:2]] == [1999, 2001]
    assert [r["hostname"] for _, r in rows[:2]] == ["example.org", "www.example.org"]
    assert all(r["schema_profile"] == "auk-fulltext-v1" for _, r in rows[:2])


@pytest.mark.parametrize("chunk", [1, 2, 7, 64, 65536])
def test_projected_csv_framing_survives_chunk_boundaries_and_quotes(chunk, monkeypatch):
    monkeypatch.setattr(packages, "TEXT_CHUNK", chunk)
    data = '"a",b,"c, d","discard\\\"and ""keep framing""\r\nnext"\r\n' + 'x,y,z,tail'
    rows = list(packages._csv_rows(io.StringIO(data), {0, 1, 2}))
    assert rows == [({0: "a", 1: "b", 2: "c, d"}, 4, set()),
                    ({0: "x", 1: "y", 2: "z"}, 4, set())]


def test_fulltext_discards_large_content_and_keeps_later_rows(tmp_path, monkeypatch):
    monkeypatch.setattr(packages, "HEADER_PROBE_CHARS", 32)
    data = ('19990102,example.org,http://example.org/,"' + "text," * 20000 + '"\n'
            '20000102,example.org,http://www.example.org/,next\n').encode()
    path = tmp_path / "opaque-input"
    path.write_bytes(data)
    rows = list(packages.records(path, task("archive-auk", source_url="https://source.example.org/12-fulltext.txt")))
    assert len(rows) == 2 and all(kind == "observation" for kind, _ in rows)
    assert [row["observed_year"] for _, row in rows] == [1999, 2000]


@pytest.mark.parametrize("header", [False, True])
def test_projected_metadata_has_no_arbitrary_field_length_truncation(tmp_path, header):
    original = "http://www.example.org/?long=" + "x" * 70000
    prefix = "crawl_date,domain,url,content\n" if header else ""
    path = tmp_path / "input"
    path.write_text(prefix + f"19990102,example.org,{original},text\n", encoding="utf-8")
    rows = list(packages.records(path, task("archive-auk", source_url="https://source.example.org/12-fulltext.txt")))
    assert len(rows) == 1 and rows[0][0] == "observation"
    assert rows[0][1]["original_url"] == original


def test_headered_graph_source_has_date_but_link_target_is_reference_only(tmp_path):
    path = tmp_path / "graph.csv"
    path.write_text('crawl_date,src,dest,anchor\n19990102,http://www.example.org/,http://linked.example.net/,label\n', encoding="utf-8")
    rows = list(packages.records(path, task("archive-auk")))
    assert len(rows) == 2
    source, target = [record for _, record in rows]
    assert source["kind"] == "archive_derivative_capture_hint" and source["observed_year"] == 1999
    assert target["kind"] == "archive_derivative_reference_hint" and target["observed_year"] is None
    assert target["source_observed_year"] == 1999 and target["year_evidence_for_target"] is False
    assert target["field_provenance"]["original_url"] == "dest"


def test_parquet_graph_and_invalid_dates_never_make_target_years(tmp_path):
    path = tmp_path / "graph.parquet"
    path.write_bytes(parquet_bytes({"crawl_date": ["19990102", "19990230", "1999"],
                                   "src": ["http://source.example.org/"] * 3,
                                   "dest": ["http://target.example.org/"] * 3,
                                   "anchor": ["reference"] * 3}))
    rows = list(packages.records(path, task("archive-parquet")))
    assert [kind for kind, _ in rows] == ["observation", "observation", "rejection", "rejection"]
    assert rows[1][1]["observed_year"] is None


@pytest.mark.parametrize("columns, reason", [
    ({"domain": ["example.org"], "count": [99]}, "archive_derivative_aggregate_only"),
    ({"crawl_date": ["19990102"], "src_domain": ["example.org"], "dest_domain": ["other.org"], "count": [12]}, "archive_derivative_aggregate_only"),
    ({"hostname": ["example.org"], "year": [1999]}, "archive_derivative_unknown_schema"),
])
def test_aggregate_and_unknown_parquet_schemas_are_diagnostics(tmp_path, columns, reason):
    path = tmp_path / "1999.parquet"
    path.write_bytes(parquet_bytes(columns))
    rows = list(packages.records(path, task("archive-parquet")))
    assert len(rows) == 1 and rows[0][0] == "rejection" and rows[0][1]["reason"] == reason


def test_tar_unknown_tables_and_graphs_do_not_invent_evidence(tmp_path):
    path = archive(tmp_path, [("1-domains.txt", b"example.org,123\n"),
                              ("1-domain-graph.csv", b"19990102,example.org,other.org,5\n"),
                              ("1.graphml", b"<graphml/>"), ("1.gexf", b"<gexf/>"),
                              ("unknown.csv", b"http://example.org/,1999\n"),
                              ("_SUCCESS", b""), (".part-1.crc", b"ignored")])
    rows = list(packages.records(path, task()))
    assert len(rows) == 6 and [kind for kind, _ in rows] == ["rejection"] * 4 + ["observation", "source_link"]
    reference, link = rows[-2][1], rows[-1][1]
    assert reference["hostname"] == "example.org" and reference["kind"] == "csv_reference"
    assert reference["original_url"] == link["url"] == "http://example.org/"
    assert reference["csv_record"] == link["csv_record"]
    assert all(row["archive_member"]["member_name"] == "unknown.csv"
               and row["year_evidence_for_target"] is False for row in (reference, link))
    assert all(row.get("observed_year") is None for _, row in rows)


def test_gzip_trailer_corruption_aborts_even_after_complete_tar_members(tmp_path):
    path = archive(tmp_path, [("1-fulltext.txt", b"19990102,example.org,http://example.org/,text\n")])
    raw = bytearray(path.read_bytes())
    raw[-8] ^= 1  # Damage CRC, leaving the TAR content and framing intact.
    path.write_bytes(raw)
    with pytest.raises(gzip.BadGzipFile, match="CRC"):
        list(packages.records(path, task()))


def test_unknown_parquet_member_is_diagnostic_and_later_csv_is_still_read(tmp_path):
    unknown = parquet_bytes({"title": ["1999 mention is not a date"]})
    path = archive(tmp_path, [("unknown.parquet", unknown),
                              ("1-fulltext.txt", b"20010102,example.org,http://www.example.org/,text\n")],
                   compressed=False)
    rows = list(packages.records(path, task()))
    assert rows[0][0] == "rejection" and rows[0][1]["reason"] == "archive_derivative_unknown_schema"
    assert rows[1][0] == "observation" and rows[1][1]["observed_year"] == 2001


def test_member_paths_are_opaque_and_links_never_extract(tmp_path):
    link = tarfile.TarInfo("shortcut")
    link.type, link.linkname = tarfile.SYMTYPE, "../outside"
    outside = tmp_path / "outside.txt"
    outside.write_bytes(b"unchanged")
    names = ["../outside.txt", "/absolute.txt", "C:/windows.txt"]
    path = archive(tmp_path, [(name, b"http://literal.example/\n") for name in names] + [("link", link)])
    rows = list(packages.records(path, task()))
    assert [kind for kind, _ in rows] == ["observation", "source_link"] * 3 + ["rejection"]
    links = [row for kind, row in rows if kind == "source_link"]
    assert [row["archive_member"]["member_name"] for row in links] == names
    assert all(row["url"] == "http://literal.example/" for row in links)
    assert all(row["observed_year"] is None for kind, row in rows if kind == "observation")
    assert rows[-1][1]["reason"] == "archive_package_unsafe_member"
    assert outside.read_bytes() == b"unchanged"
    assert not (tmp_path.parent / "outside").exists()


def test_common_crawl_origin_and_member_metadata_are_excluded(tmp_path):
    path = tmp_path / "source.parquet"
    path.write_bytes(parquet_bytes({"crawl_date": ["19990102"], "url": ["http://example.org/"],
                                   "http_status_code": ["200"], "archive_filename": ["crawl/CC-MAIN-2020.warc.gz"]}))
    with pytest.raises(ValueError, match="Common Crawl"):
        list(packages.records(path, task("archive-parquet", origin_family="Common Crawl")))
    rows = list(packages.records(path, task("archive-parquet")))
    assert rows[0][0] == "rejection" and rows[0][1]["reason"] == "common_crawl_corpus_excluded"


def test_duplicate_member_names_have_distinct_locators(tmp_path):
    raw = b"19990102,example.org,http://example.org/,text\n"
    path = archive(tmp_path, [("1-fulltext.txt", raw), ("1-fulltext.txt", raw)])
    rows = list(packages.records(path, task()))
    assert len(rows) == 2
    assert rows[0][1]["locator"] != rows[1][1]["locator"]


@pytest.mark.parametrize("value, expected", [
    ("20000229", (2000, "day")), (19991231, (1999, "day")),
    ("19990102030405", (1999, "second")), ("1999-01-02", (1999, "day")),
    ("1999-01-02T03:04:05Z", (1999, "second")),
    ("1999-01-02T03:04:05.123+00:00", (1999, "subsecond")),
    ("2000-01-01T00:30:00+01:00", (1999, "second")),
    ("1999-12-31T23:30:00-01:00", (2000, "second")),
    ("2000-01-01T00:30:00.123+01:00", (1999, "subsecond")),
    ("2000-01-01T00:30:00", (2000, "second")),
    ("1999-12-31T23:30:00", (1999, "second")),
    ("20000101", (2000, "day")),
    ("1999-12-31", (1999, "day")),
    (date(1999, 1, 2), (1999, "day")),
    (datetime(1999, 1, 2, tzinfo=timezone.utc), (1999, "second")),
])
def test_native_calendar_dates_and_precisions(value, expected):
    assert packages.capture_date(value) == expected


def test_offset_normalization_preserves_raw_capture_value_in_observations(tmp_path):
    dates = ["2000-01-01T00:30:00+01:00", "1999-12-31T23:30:00-01:00", "20000101"]
    path = tmp_path / "pages.parquet"
    path.write_bytes(parquet_bytes({"crawl_date": dates, "url": ["http://example.org/"] * 3,
                                   "content": ["text"] * 3}))
    rows = list(packages.records(path, task("archive-parquet")))
    assert [row["crawl_date"] for _, row in rows] == dates
    assert [row["observed_year"] for _, row in rows] == [1999, 2000, 2000]
    assert [row["date_precision"] for _, row in rows] == ["second", "second", "day"]


@pytest.mark.parametrize("value", [None, True, 1999, "1999", "19990229", "1999-02-30",
                                    "19990102030499", "1999-01", "collection-1999", 19990102.0,
                                    "0001-01-01T00:00:00+01:00", "9999-12-31T23:59:59-01:00"])
def test_unusable_dates_are_not_guessed(value):
    with pytest.raises(ValueError):
        packages.capture_date(value)


def test_unterminated_csv_fails_instead_of_committing_partial_record(tmp_path):
    path = tmp_path / "bad"
    path.write_bytes(b'19990102,example.org,http://example.org/,"unterminated')
    with pytest.raises(ValueError, match="unterminated"):
        list(packages.records(path, task("archive-auk", source_url="https://source.example.org/1-fulltext.txt")))


def test_headerless_unknown_name_needs_schema_even_with_year_in_filename(tmp_path):
    path = tmp_path / "1999.txt"
    path.write_bytes(b"19990102,example.org,http://example.org/,text\n")
    rows = list(packages.records(path, task("archive-auk", source_url="https://source.example.org/1999.txt")))
    assert rows[0][0] == "rejection" and rows[0][1]["reason"] == "archive_derivative_unknown_schema"
