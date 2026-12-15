from decimal import Decimal
import pytest

from creeperman.recall_evidence import assess, exact_capture, integrity, diagnostic_scope

TLDS = {"org","com","in","uk","au"}
BASE = dict(source_family="retained_cdx_json", source_file="capture.json",
            capture_timestamp="19990101120001", capture_status="200",
            original_url="http://Example.org:80/page", locator="line:4", sha256="f"*64,
            source_url="https://web.archive.org/cdx/search/cdx?url=example.org")
H = "example.org"


@pytest.mark.parametrize("name", ["www.com", "a.xtl", "x.org.org", "q.site.org.site.org",
                                  "example.org/", "1.2.3.4", "-a.org", "u@v.org", "x..uk"])
def test_quarantine_including_syntactically_valid_noise(name):
    assert assess(name, 1999, {}, TLDS)[0] == "hostname_quarantine"


def test_tld_inventory_required_and_variant_preserved():
    with pytest.raises(ValueError):
        integrity(H, set())
    assert not integrity("www.example.org", TLDS)
    assert not integrity("abc.uk", TLDS)
    assert not exact_capture(BASE, "www.example.org", 1999)
    assert not exact_capture(BASE, H, 2000)
    assert not exact_capture(dict(BASE,capture_timestamp="19990230121212"), H, 1999)
    assert not exact_capture(dict(BASE,original_url="ftp://example.org"), H, 1999)


@pytest.mark.parametrize("status,kind", [("200","archive_200_review"),("302","archive_redirect_review"),
                                         ("404","archive_error_review"),("-","archive_condition_unconfirmed")])
def test_capture_review_is_not_granted_on_status_alone(status, kind):
    assert assess(H, 1999, dict(BASE,capture_status=status), TLDS)[0] == kind
    assert assess(H, 2000, dict(BASE,capture_status=status), TLDS)[0] == "archive_incomplete"


@pytest.mark.parametrize("item,reason", [
    ({"member":"src/config.mk.in"}, "matches_member_filename"),
    ({"flags":["possible_file_or_code_token"]}, "file_or_code_review"),
    ({"risk":"possible file name, archive path or source code token"}, "file_or_code_review"),
    ({"role":"ambiguous_filename"}, "file_or_code_review"),
    ({"flags":["publication_title_differs_from_metadata_date"]}, "publication_year_conflict"),
])
def test_software_and_ocr(item,reason):
    assert assess("config.mk.in", 1998, item, TLDS) == ("semantic_review",[reason])


def test_relink_new_evidence_exact_key_without_elevating_raw_clues():
    text = dict(source_family="public_mbox_test", year_evidence_for_target=False,role="url_hostname")
    assert assess(H,1999,text,TLDS)[0] == "mail_or_post_mention"
    assert assess(H,1999,text,TLDS,local_group="directory")[0] == "local_proposal"
    assert assess(H,1999,text,TLDS,local_group="directory",withheld=True)[0] == "prior_exclusion"
    assert assess(H,None,BASE,TLDS)[0] == "outside_core_or_undated"
    assert assess(H,1999,{"role":"registration"},TLDS)[0] == "registry_or_dispute"
    assert assess(H,1999,{"source_family":"periodical_ocr_web"},TLDS)[0] == "ocr_mention"
    assert assess(H,1999,{"role":"web_url_host","member_date":"1999-11-01"},TLDS)[0] == "no_independent_web_year_binding"


def test_no_diagnostic_threshold_arithmetic():
    report=diagnostic_scope(Decimal("76430446.4446"))
    assert report["minimum"] == "764304.464446" and not report["submission_ready"]
    assert all(report[k] is None for k in ("remaining","qualified_eed","growth_percent","confirmed_increment"))

