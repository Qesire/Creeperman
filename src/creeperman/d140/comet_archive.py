"""Read only dated publisher links in the mathematics education newsletter."""
from datetime import date
from urllib.parse import urlsplit
import re

MONTHS = "January February March April May June July August September October November December".split()


def parse(name, page, url):
    src = urlsplit(url)
    if (name != "cometedu" or src.scheme != "https" or src.netloc != "cmpso.org"
            or src.query or src.fragment or len(page.select("title")) != 1 or page.find("base")):
        return
    heading = page.title.get_text(" ", strip=True)
    index = re.fullmatch(r"/comet/page/([1-9][0-9]?)/", src.path)
    if index and not re.fullmatch(
            r"California Online Mathematics Education Times \(COMET\) [–-] Page "+index[1]+
            r" [–-] California Mathematics Project", heading):
        return
    if not index and not (src.path == "/category/comet/2000/" and "2000" in heading and "California Mathematics Project" in heading):
        return
    relevant = False
    for a in page.select("a[href]"):
        label = " ".join(a.get_text(" ", strip=True).split())
        m = re.fullmatch(r"COMET • Vol\. ([12]), No\. ([0-9]{1,2}) [–-] ([0-9]{1,2}) ([A-Za-z]+) (200[01])", label)
        if not m or m[4] not in MONTHS or int(m[5]) != 1999+int(m[1]) or not int(m[2]):
            continue
        try:
            issued = date(int(m[5]), MONTHS.index(m[4])+1, int(m[3]))
        except ValueError:
            continue
        slug = f"https://cmpso.org/comet-vol-{m[1]}-no-{int(m[2])}-{issued.day}-{m[4].lower()}-{issued.year}/"
        if a["href"] == slug:
            relevant = True
            yield a["href"], issued.isoformat(), label
    if relevant and index:
        for a in page.select("a[href]"):
            m = re.fullmatch(r"https://cmpso[.]org/comet/page/([0-9]+)/", a["href"])
            if m and int(m[1]) == int(index[1])-1 and a.get_text(strip=True) in ("Previous", m[1]):
                yield a["href"], None, "COMET page "+m[1]
                return
