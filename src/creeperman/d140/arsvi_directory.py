"""Review candidates for the dated Japanese arsvi.com registration lists."""
from __future__ import annotations

from datetime import date
import hashlib
import re

from .common import require
from .ncsa_directory import _match
from .publisher_directories import _Page, _entry, _norm

ROOT = "https://www.arsvi.com/0h/0.htm"
ROUTE = (r"/0h/0(1996|1998|1999|2000)\.htm", 3, "A5", "directory", "arsvi-guide", "jp")
RECIPE = "arsvi-registration-v1"
_VOLUME = re.compile(re.escape("https://www.arsvi.com") + ROUTE[0])
_COUNTS = {1996: 112, 1998: 278, 1999: 1707, 2000: 306}


def check_index(text):
    page = _Page(text.encode())
    headers = page.find("h1")
    require(page.title() == "関連ホームページ，等" and len(headers) == 1
            and page.text(headers[0]) == page.title(), "wrong arsvi index")


def years(url, label, before):
    match = _VOLUME.fullmatch(url)
    if not match or label != "別に掲載":
        return ()
    year = int(match[1])
    time_label = "1996～1997" if year == 1996 else str(year)
    if before != f"※{time_label}年登録分（{_COUNTS[year]}）は":
        return ()
    return (1996, 1997) if year == 1996 else (year,)


_STAMP = re.compile(r"●(?:(?:新規)?登録：)?([0-9]{4})(0[1-9]|1[0-2])"
                    r"(?:～(0[1-9]|1[0-2])|([0-9]{2}))?(?:（[0-9]+）)?")
_REVISED = re.compile(r"訂正|変更|移転|閉鎖|削除|差し替え|（旧|旧URL|×")


class _Registrations(_Page):
    def __init__(self, raw):
        self.locations = {}
        super().__init__(raw.decode("cp932").encode())
        self.sha256 = hashlib.sha256(raw).hexdigest()

    def handle_data(self, data):
        if data.lstrip().startswith("●") and (not self.stack or self.stack[-1][1] is not None):
            line, column = self.getpos()
            prefix = data[:data.index("●")]
            line += prefix.count("\n")
            column = len(prefix.rsplit("\n", 1)[1]) if "\n" in prefix else column + len(prefix)
            self.locations[len(self.lines)-1] = f"{line}:{column}"
        super().handle_data(data)


def _proposal(page, url, issue, stamp, rows, links):
    i, label = rows[0]
    year, edition, header, pos = stamp
    if len(rows) > 6 or not label[1:].strip() or any(
            _REVISED.search(s) or "◆" in s[1:] for _, s in rows):
        return None
    fields = [a for n, _ in rows for a in links.get(n, [])
              if re.match(r"https?://", a.attrs["href"], re.I)]
    if len(fields) != 1:
        return None
    link, = fields
    href = link.attrs["href"]
    if (not href.isascii() or len(href) > 16384 or re.search(r'[\x00-\x20\x7f"<>\\]', href)
            or re.match(r"https?://[^/?#]*@", href, re.I)):
        return None
    printed = page.text(link)
    addresses = sum(len(re.findall(r"https?://", text, re.I)) for _, text in rows)
    if year < 1998 and link.line == i and printed in ("ホームページ", "ページ") and not addresses:
        # Early issues sometimes mark the website field explicitly on the
        # name line instead of printing the URL on the following line.
        if not label[1:].split(printed)[0].strip():
            return None
    else:
        text = dict(rows)[link.line]
        if year < 1998:
            text = text.removeprefix("Worldwide Web:").strip()
        if addresses != 1 or text != printed or not _match(href, printed):
            return None
    return _entry(page, url, link, RECIPE, year, edition=edition, issue=issue, listing=label[1:].strip(),
                  link_text=printed, date_location=pos, entry_location=f"registration a[href] {link.at}",
                  date_basis=f"{issue} registration {pos} {header}")


def _stamp(volume, header, location):
    if not header.startswith("●新規登録：") and header not in ("●登録：199809", "●199906（384）"):
        return None
    match = _STAMP.fullmatch(header)
    if not location or not match:
        return None
    year, month = int(match[1]), int(match[2])
    if year != volume and (volume, year) != (1996, 1997):
        return None
    edition = f"{year}-{month:02d}"
    if match[3]:
        if month >= int(match[3]):
            return None
        edition = str(year)
    if match[4]:
        try:
            edition = date(year, month, int(match[4])).isoformat()
        except ValueError:
            return None
    return year, edition, header, location


def entries(url, body):
    require(isinstance(body, bytes), "arsvi directory requires original bytes")
    volume = _VOLUME.fullmatch(url)
    if not volume:
        return []
    year = int(volume[1])
    try:
        page = _Registrations(body)
    except UnicodeDecodeError:
        return []
    issue = page.title()
    mastheads = page.find("h1")
    expected = f"ホームページ集：{year}年掲載分（{_COUNTS[year]}）"
    title = f"リンク集（{year}年）"
    if year == 1996:
        title = expected = "ホームページ：1996～1997掲載分"
    elif year == 1998:
        expected = "ホームページ：1998掲載分（278）"
    if issue != title or len(mastheads) != 1 or page.text(mastheads[0]) != expected:
        return []
    links = {}
    for link in page.find("a"):
        if link.attrs.get("href"):
            links.setdefault(link.line, []).append(link)
    stamp, rows, result = None, [], []
    for n, parts in enumerate(page.lines):
        text = _norm("".join(parts))
        if not text or n <= mastheads[0].line:
            continue
        if text.startswith(("●", "◆", "UP:", "REV:")):
            if rows and stamp:
                proposal = _proposal(page, url, issue, stamp, rows, links)
                if proposal:
                    result.append(proposal)
            rows = []
            if text.startswith(("UP:", "REV:")):
                break
            if text.startswith("●"):
                stamp = _stamp(year, text, page.locations.get(n))
                continue
        if text.startswith("◆") or rows:
            rows.append((n, text))
    else:
        # A complete body can close the last listing without an UP/REV
        # footer. Do not accept an unterminated, possibly cut-off record.
        if rows and stamp and re.search(rb"</(?:body|html)\s*>\s*$", body, re.I):
            proposal = _proposal(page, url, issue, stamp, rows, links)
            if proposal:
                result.append(proposal)
    return result
