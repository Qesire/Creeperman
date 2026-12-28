"""Translate paid calendars into proposals for the operator's search handoff.

No requests or provider enrollment. Only use index bodies whose digest, URL,
role, service and status are bound to the operator's GET journal. A date is
an original selection hint only. Same-site links must be visible and dated.
"""
from datetime import date
import hashlib
import json
from pathlib import Path
import re
from urllib.parse import urljoin, urldefrag, urlsplit

HOST = {"dgcr": "bn.dgcr.com", "tidbitsjp": "jp.tidbits.com", "bitonline": "www.b-i-t-online.de"}
MONTHS = "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split()


def text(element):
    return element.get_text(" ", strip=True) if element else ""


def digital(page, title, path):
    issued = re.fullmatch(r"/archives/(199[89]|200[01])/(0[1-9]|1[012])/", path)
    if not issued or title != f"{issued[1]}年{int(issued[2])}月に掲載した記事一覧 - 日刊デジクリ":
        return
    for link in page.select("dd > ul > li > a[href]"):
        u = link["href"]
        folder = re.fullmatch(r"https://bn[.]dgcr[.]com/archives/(199[89]|200[01])/(0[1-9]|1[012])/", u)
        year = text(link.parent.parent.parent.find_previous_sibling("dt"))
        if folder and year == folder[1]+"年" and text(link) == folder[2]+"月":
            yield u, None, "Calendar "+year+text(link)
    for link in page.select("dl.archive-entry-list > dd > a[href]"):
        stamp = text(link.parent.find_previous_sibling())
        match = re.fullmatch(r"(\d{4})年(\d{2})月(\d{2})日", stamp)
        if not match or match.groups()[:2] != issued.groups():
            continue
        try:
            day = date(*map(int, match.groups()))
        except ValueError:
            continue
        address = link["href"]
        if (re.fullmatch(r"https://bn[.]dgcr[.]com/archives/"+day.strftime("%Y%m%d")+r"[0-9]{6}[.]html", address)
                and re.fullmatch(r"\[[0-9]{3,5}\]\s*\S.*", text(link))):
            yield address, day.isoformat(), text(link)


def tidbits(page, title, path):
    issued = re.fullmatch(r"/archive(199[6-9]|200[01])[.]html", path)
    if not issued or title != f"TidBITS 日本語版バックナンバー {issued[1]} 一覧表":
        return
    for link in page.select("a[href]"):
        u = link["href"]
        label = text(link)
        period = re.fullmatch(r"archive(199[6-9]|200[01])[.]html#t\1", u)
        if period and label.startswith(period[1]+"年 日本語版 "):
            yield urldefrag(u).url, None, label
        m = re.fullmatch(r"TidBITS-jp-([0-9]{3})[.]html", u)
        day = re.fullmatch(r"([0-9]{3})/([0-9]{2})-([A-Z][a-z]{2})", label)
        if not m or not day or m[1] != day[1] or day[3] not in MONTHS:
            continue
        table = link.find_parent("table")
        heading = " ".join(text(table.select_one("caption strong")).split()) if table else ""
        numbers = re.fullmatch(r"(199[6-9]|200[01])年 日本語版 [(]([0-9]{3})-([0-9]{3})[)] バックナンバー", heading)
        if (not numbers or not table.get("summary", "").startswith(numbers[1]+"年")
                or not int(numbers[2]) <= int(m[1]) <= int(numbers[3])):
            continue
        try:
            stamp = date(int(numbers[1]), MONTHS.index(day[3])+1, int(day[2]))
        except ValueError:
            continue
        yield u, stamp.isoformat(), "TidBITS 日本語版 "+label


def library(page, title, path):
    m = re.fullmatch(r"/archiv(99|00|01)[.]htm", path)
    if not m:
        return
    year = 1999 if m[1] == "99" else 2000+int(m[1])
    if title != "B.I.T.online Archiv "+str(year):
        return
    for link in page.select("a[href]"):
        u = link["href"]
        if u in ("archiv99.htm", "archiv00.htm", "archiv01.htm") and text(link) in ("1999","2000","2001") and u[6:8] == text(link)[-2:]:
            yield u, None, "B.I.T.online "+text(link)
        hit = re.fullmatch(fr"archiv/{year}-0([1-4])(?:/index|-idx)[.]html", u)
        if hit and text(link) == f"Heft {hit[1]}/{year}":
            yield u, str(year), "B.I.T.online "+text(link)


def propose(event, body):
    from bs4 import BeautifulSoup

    name = event["service"]
    sha = hashlib.sha256(body).hexdigest()
    if (event["k"] != "http" or event.get("phase") != "index" or event.get("status") != 200
            or name not in HOST or sha != event["sha"] or len(body) != event["size"]):
        raise ValueError("unbound index")
    host, url = HOST[name], event["url"]
    src = urlsplit(url)
    if src.scheme != "https" or src.netloc != host or src.query or src.fragment:
        raise ValueError("unexpected calendar origin")
    page = BeautifulSoup(body, "html.parser")
    if page.find("base") or len(page.select("title")) != 1:
        return
    parser = {"dgcr": digital, "tidbitsjp": tidbits, "bitonline": library}[name]
    for path, published, label in parser(page, text(page.title), src.path):
        target = urljoin(url, path)
        if target == url or len(label) > 480:
            continue
        if not target.startswith("https://"+host+"/"):
            raise ValueError("different authority")
        item = dict(group=name, host=host, kind="serial", url=target, index_url=url, index_sha256=sha,
                    note=f"Publisher issue list at {url} with matching link and heading.")
        if published:
            item.update(published=published, title=label)
        yield item


def harvest(root):
    items = {}
    with (root/"stream.jsonl").open("rb") as log:
        for raw in log:
            if not raw.endswith(b"\n") or not raw.startswith(b'{"k":"http"'):
                continue
            event = json.loads(raw)
            if event["phase"] != "index" or event["status"] != 200 or event["service"] not in HOST:
                continue
            sha = event["sha"]
            if not re.fullmatch("[a-f0-9]{64}", sha):
                raise ValueError("invalid index digest")
            for row in propose(event, (root/"indexes"/(sha+".body")).read_bytes()):
                prior = items.setdefault(row["url"], row)
                if prior.get("published") != row.get("published"):
                    raise ValueError("ambiguous publication date")
    return list(items.values())


if __name__ == "__main__":
    import sys
    print(json.dumps(harvest(Path(sys.argv[1])), ensure_ascii=False))
