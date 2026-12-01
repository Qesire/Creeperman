import hashlib
import runpy
from pathlib import Path


inventory = runpy.run_path(str(Path(__file__).resolve().parents[1] / "scripts/ie_channel_inventory.py"))["inventory"]


def test_root_publisher_and_description_stay_paired(tmp_path):
    cabinet = tmp_path / "region"
    cabinet.mkdir()
    body = (b'<?XML ENCODING="UTF-8"?><CHANNEL HREF="http://www.example.org/root?a=1&amp;b=2">'
            b'<SELF HREF="http://other.example/"/><ITEM HREF="http://item.example/">'
            b'<ABSTRACT>Item description</ABSTRACT></ITEM><ABSTRACT>Publisher &amp; service</ABSTRACT>'
            b'<CHANNEL HREF="http://child.example/"><ABSTRACT>Nested</ABSTRACT></CHANNEL></CHANNEL>')
    (cabinet / "Guide.CDF").write_bytes(body)
    assert list(inventory(tmp_path)) == [{
        "member": "region/Guide.CDF", "sha256": hashlib.sha256(body).hexdigest(),
        "original_url": "http://www.example.org/root?a=1&b=2", "hostname": "www.example.org",
        "description": "Publisher & service",
    }]


def test_damaged_publisher_url_is_reported(tmp_path):
    (tmp_path / "guide.cdf").write_bytes(b'<?XML ENCODING="UTF-8"?><CHANNEL HREF="http://bad\xff.example/"/>')
    row, = inventory(tmp_path)
    assert row["decoding_replacements"] == 1
    assert row["parse_error"] == "undecodable channel URL"
    assert "hostname" not in row
