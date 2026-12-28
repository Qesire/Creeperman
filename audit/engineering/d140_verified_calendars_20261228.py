"""Translate paid calendars into proposals for the operator's search handoff.

No requests or provider enrollment. Only use index bodies whose digest, URL,
role, service and status are bound to the operator's GET journal. A date is
an original selection hint only. Same-site links must be visible and dated.
"""
import hashlib
import json
from pathlib import Path
import re
from urllib.parse import urlsplit

from creeperman.d140.edition_calendar import HOST, parse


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
    for target, published, label in parse(name, page, url):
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
