"""List publisher endpoints in extracted Internet Explorer channel files (offline)."""
import argparse
import hashlib
import json
import re
from html.parser import HTMLParser
from pathlib import Path

from creeperman.core import url_host


class Channel(HTMLParser):
    def __init__(self):
        super().__init__()
        self.depth = 0
        self.root_seen = False
        self.root_closed = False
        self.href = None
        self.in_abstract = False
        self.description = []
        self.item_depth = 0

    def handle_starttag(self, tag, attrs):
        if tag == "channel":
            if not self.root_seen:
                self.href = dict(attrs).get("href")
                self.root_seen = True
            self.depth += 1
        elif tag == "item":
            self.item_depth += 1
        elif tag == "abstract" and self.depth == 1 and not self.root_closed and not self.item_depth:
            self.in_abstract = True

    def handle_endtag(self, tag):
        if tag == "channel":
            self.depth = max(0, self.depth - 1)
            if not self.depth:
                self.root_closed = True
        elif tag == "item":
            self.item_depth = max(0, self.item_depth - 1)
        elif tag == "abstract":
            self.in_abstract = False

    def handle_data(self, data):
        if self.in_abstract:
            self.description.append(data)

    def unknown_decl(self, data):
        if data.startswith("CDATA["):
            self.handle_data(data[6:])


def inventory(root):
    for member in sorted(p for p in root.rglob("*") if p.is_file() and p.suffix.lower() == ".cdf"):
        raw = member.read_bytes()
        encoding = re.search(rb"""encoding\s*=\s*["']([\w.-]+)["']""", raw[:256], re.I)
        parser = Channel()
        row = {"member": member.relative_to(root).as_posix(), "sha256": hashlib.sha256(raw).hexdigest()}
        try:
            text = raw.decode(encoding[1].decode("ascii") if encoding else "windows-1252", errors="replace")
            if "\ufffd" in text:
                row["decoding_replacements"] = text.count("\ufffd")
            parser.feed(text)
            parser.close()
            url = (parser.href or "").strip()
            if "\ufffd" in url:
                raise ValueError("undecodable channel URL")
            row.update(original_url=url, hostname=url_host(url), description="".join(parser.description).strip())
        except (LookupError, ValueError) as exc:
            row["parse_error"] = str(exc)
        yield row


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("directory", type=Path, help="extracted CDF files, one subdirectory per cabinet")
    root = cli.parse_args().directory
    if not root.is_dir():
        cli.error("directory must exist")
    for record in inventory(root):
        print(json.dumps(record, ensure_ascii=True))
