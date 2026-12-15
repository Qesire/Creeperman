"""Discover actual archive links and bind URL observations to individual messages."""
from dataclasses import dataclass
from email.utils import parsedate_to_datetime
from hashlib import sha256
from urllib.parse import urljoin, urlsplit
import gzip
import io
import re

MONTHS = 'January February March April May June July August September October November December'.split()
LINK = re.compile(rb"""(?i)<a\s+[^>]*?\bhref\s*=\s*["']([^"'<>]+)["']""")
MONTH = re.compile(r'(199[6-9]|200[01])-([A-Z][a-z]+)\.txt(?:\.gz)?')
ENVELOPE = re.compile(rb'(?m)^From [^\r\n]{1,1024}\r?$')
DATE = re.compile(rb'(?im)^date:[ \t]*([^\r\n]+)')
BREAK = re.compile(rb'\r?\n\r?\n')


@dataclass(frozen=True, order=True)
class Archive:
    year: int
    month: int
    url: str
    catalogue_sha256: str
    offset: int


def discover_months(index_url, html):
    """Use explicit sibling links. Multiple listings of a month give one task."""
    root = urlsplit(index_url)
    if root.scheme != 'https' or not root.hostname or root.username or root.query or root.fragment:
        raise ValueError('invalid index')
    digest = sha256(html).hexdigest()
    found = {}
    for link in LINK.finditer(html):
        filename = link[1].decode('ascii', 'replace')
        match = MONTH.fullmatch(filename)
        if not match or match[2] not in MONTHS:
            continue
        year, month = int(match[1]), MONTHS.index(match[2]) + 1
        key = year, month
        if key not in found or (filename.endswith('.gz') and not found[key].url.endswith('.gz')):
            found[key] = Archive(year, month, urljoin(index_url, filename), digest, link.start(1))
    return sorted(found.values(), reverse=True)


def dated_bodies(item, raw, limit=64 << 20):
    """Yield ISO date, absolute decoded offsets and original body bytes."""
    if item.url.endswith('.gz'):
        with gzip.GzipFile(fileobj=io.BytesIO(raw)) as stream:
            data = stream.read(limit + 1)
    else:
        data = raw
    if len(data) > limit or not ENVELOPE.match(data):
        raise ValueError('not a bounded mailbox')
    pos = 0
    for delimiter in ENVELOPE.finditer(data, 1):
        yield from _one(item, data, pos, delimiter.start())
        pos = delimiter.start()
    yield from _one(item, data, pos, len(data))


def _one(item, data, start, end):
    boundary = BREAK.search(data, start, min(end, start + 65536))
    if not boundary:
        return
    headers = data[start:boundary.start()]
    matches = list(DATE.finditer(headers))
    if len(matches) != 1 or re.search(rb'(?im)^content-(?:transfer-encoding:\s*base64|disposition:\s*attachment)', headers):
        return
    match = matches[0]
    try:
        stamp = parsedate_to_datetime(match[1].decode('ascii')).date()
    except (ValueError, TypeError, OverflowError, IndexError):
        return
    if (stamp.year, stamp.month) != (item.year, item.month):
        return
    yield stamp.isoformat(), start + match.start(1), boundary.end(), data[boundary.end():end]
