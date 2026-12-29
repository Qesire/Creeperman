"""Use the paid Watch calendar and two original parser channels, without a second GET."""
from pathlib import Path

from .. import source_review
from . import directory_replay, portal, watch_periods, watch_review
from .common import decode, fingerprint, require
from .publisher_directories import _norm


class Calendar:
    def __init__(self, frontier, indexes):
        self.frontier = frontier
        self.indexes = Path(indexes)
        self.cache = {}

    def get(self, url):
        day = watch_periods.daily_issue(url)
        if day is None:
            return None
        key = "watchreview"+str(day.year)
        if key not in self.cache:
            path = self.indexes/key/"index.json"
            if not path.is_file():
                return None
            with portal.readonly(self.frontier) as db:
                body, proof = directory_replay.verified_page(db,decode(path.read_bytes()))
            require(proof["url"]==watch_periods.PAGES[key],"different annual issue")
            self.cache[key] = {r["url"]:(r,proof) for r in watch_periods.candidates(key,body)}
        return self.cache[key].get(url)


def entries(source, manifest, rows, calendar):
    url = source["source_url"]
    day = watch_periods.daily_issue(url)
    item, index = calendar
    if not day or (source.get("origin_family"),source.get("contract"))!=("watchday","directory-watchday-v1"):
        return []
    require(source["task_id"]==manifest["task_id"] and source["input"]==manifest["binding"]["input"]
            and item["url"]==url and item["year"]==day.year and item["index_sha256"]==index["sha256"]
            and item["index"]==index["url"]==watch_periods.PAGES["watchreview"+str(day.year)]
            and index["provider"]==source["provider"] and index["attempt_id"]!=manifest["attempt_id"],
            "foreign watch calendar")
    # Match the editor's printed address to its navigational anchor. Ignore
    # publisher furniture. Multiple possible subjects require the raw page.
    records = [r["record"] for r in rows if r.get("record_type")=="observation"
               and r["record"].get("hostname")!="internet.watch.impress.co.jp"]
    anchors = [r for r in records if r.get("kind")=="html_reference"
               and r.get("reference_role")=="navigation" and r.get("anchor_text")==r.get("raw_reference")]
    texts = [r for r in records if r.get("kind")=="text_url"]
    if len(anchors)!=1 or len(texts)!=1:
        return []
    a,r = anchors[0],texts[0]
    address = a.get("raw_reference")
    if (not address or not address.isascii() or not address.startswith(("http://","https://"))
            or not item["title"].strip() or r.get("reference_role")!="visible_text"
            or (r.get("line_context") or "").strip()!=address or a.get("hostname")!=r.get("hostname")
            or any(x.get("source_id")!=source["source_id"] or x.get("source_original_url")!=url
                or x.get("origin_family")!="watchday" or x.get("year_evidence_for_target") is not False
                or x.get("observed_year") is not None or x.get("original_url")!=address
                or x.get("raw_reference")!=address for x in (a,r))):
        return []
    field = r.get("extraction") or {}
    nodes = field.get("text_nodes",[])
    if (field.get("status")!="accepted" or field.get("reconstruction") or len(nodes)!=1
            or field.get("channel")!="html_visible_text" or len(a.get("position",[]))!=2):
        return []
    line, col = a["position"]
    location = nodes[0].get("html_position")
    if not location or location[0]!=line or not 0<location[1]-col<=len(address)+64:
        return []
    text = r.get("context") or ""
    if text.count(address)!=1:
        return []
    before = _norm(text.partition(address)[0])
    stamp = f"－{day.year}年{day.month}月{day.day}日－"
    label = stamp+" "+item["title"]
    # Some historic tasks explicitly requested CP932 for a UTF-8 page.
    # Forward-render the known calendar label under that exact decoder.
    # Never infer missing text or change an address or a retained record.
    encoding = "literal"
    if not before.endswith(_norm(label)):
        if source.get("options",{}).get("charset")!="cp932" or not before.endswith(
                _norm(label.encode("utf-8").decode("cp932","replace"))):
            return []
        encoding = "utf8-as-cp932"
    selector = source_review.directory_entry_selector(a)
    return [dict(year=day.year,selector=selector,witness=dict(
        recipe=watch_review.RECIPE,edition=day.isoformat(),listing=item["title"],source_url=url,
        input_sha256=source["input"]["sha256"],hostname=selector["hostname"],original_url=address,
        calendar=dict(receipt=index,link=item),printed_record_sha256=fingerprint(r),display_encoding=encoding,
        entry_location=f"retained anchor {line}:{col}, visible URL {r['position']}",
        date_basis=f"Site of the Day calendar {index['url']} {item['position']}, matching printed date {stamp} and title"))]
