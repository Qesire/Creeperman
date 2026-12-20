import io
import zipfile

import pytest

from creeperman.d140 import carriers
from test_source_media import iso_file


class Copy:
    def __init__(self, body):
        self.body, self.ranges = body, []

    def authorize(self, url):
        assert url.startswith("https://archive.org/download/")

    def get(self, url, target, maximum, *, validators, byte_range):
        start, end, size = byte_range
        assert size == len(self.body) and end - start == maximum
        assert not self.ranges or validators == {"If-Match": '"tag"'}
        self.ranges.append((start, end))
        target.write(self.body[start:end])
        return 206, {"etag": '"tag"'}


@pytest.mark.parametrize("kind", ["iso9660", "archive-zip"])
def test_limited_directory_discovery(kind, tmp_path):
    if kind == "iso9660":
        payload = iso_file(tmp_path, [("/DOC/README.TXT;1", b"index"), ("/B.BIN;1", b"B"*1000000)]).read_bytes()
    else:
        b = io.BytesIO()
        with zipfile.ZipFile(b, "w") as z:
            z.writestr("B.bin", b"B"*1000000)
            z.writestr("DOC/README.TXT", b"index")
            z.writestr("../bad.htm", b"no")
            z.writestr("too-large.pdf", b"x"*(2**21+1))
        payload = b.getvalue()
    tx = Copy(payload)
    task = dict(candidate_id="a"*64, origin_family="archive", format=kind, expected_bytes=len(payload),
                source_url="https://archive.org/download/disc/test")
    rows, proof = carriers.scan(task, None, tx)
    assert sum(b-a for a,b in tx.ranges) < len(payload)//8
    assert len(rows) == 1 and rows[0]["source"]["format"] == "text"
    assert rows[0]["source"]["expected_bytes"] == 5 and proof["etag"] == '"tag"'
    assert rows[0]["source"]["source_locator"] == "candidate:" + "a"*64
    assert "year" not in str(rows)
