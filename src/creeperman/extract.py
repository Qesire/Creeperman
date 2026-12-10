"""Bounded static discovery adapters. Never execute archived code or fetch links.

Every emitted year is a clue date, not evidence that the referenced host
responded in that year. Original files remain the source of truth.
"""
from __future__ import annotations
import json
import re
import tarfile
import zipfile
import xml.etree.ElementTree as ET
from email import policy
from email.parser import BytesParser
from email.utils import parsedate_to_datetime, getaddresses
from html.parser import HTMLParser
from urllib.parse import urljoin, urlsplit
from pathlib import Path
from .core import host, url_host, timestamp_year
from .temporal import transform as temporal_claims, header_value
from .source_stream_io import opened, read_header_block
from .source_text import URL_RE, LiteralScanner, literal_rows, observation, decode_bytes

FORMATS = ("mbox","usenet-zip","webkb-tar","jisc","dmoz-rdf","pages-jsonl","text-jsonl","warc","arc")
MAX_BODY = 16 * 1024 * 1024
REPLAY = {"ia":"web.archive.org","arquivo":"arquivo.pt"}
ATTRS = {
    "a":("href",),"area":("href",),"img":("src","longdesc"),
    "script":("src",),"frame":("src",),"iframe":("src",),"link":("href",),
    "object":("data","codebase"),"embed":("src",),"form":("action",),
    "body":("background",),"input":("src",),"source":("src",),
}
_VOID_TAGS = {"area", "base", "br", "col", "embed", "hr", "img", "input", "link", "meta", "param", "source", "track", "wbr"}

def clean_url(u):
    if not isinstance(u,str) or len(u)>16384 or any(ord(c)<32 or c.isspace() for c in u):
        raise ValueError("unsafe URL spelling")
    url_host(u)
    return u

def clue(url, year, kind, loc, **detail):
    url=clean_url(url)
    return {"hostname":url_host(url),"original_url":url,"observed_year":year,
            "kind":kind,"locator":loc,**detail}

def text_clues(text, year, loc):
    for literal in literal_rows(text):
        row = observation(literal, year, loc)
        if row is not None:
            yield row


def unwrap(value, provider, replay_url=None):
    """Only unwrap recognized archive paths in declared replay context."""
    if not provider or provider not in REPLAY:
        return value, None
    p=urlsplit(value)
    if not p.netloc and value.startswith("/") and replay_url:
        value=urljoin(replay_url,value)
        p=urlsplit(value)
    if p.hostname!=REPLAY[provider]:
        return value,None
    path=p.path
    prefix=r"/web/" if provider=="ia" else r"/(?:wayback/|noFrame/replay/)"
    m=re.match(prefix+r"([0-9]{1,14})([a-z]{2}_)?/(https?://.+)",path,re.I)
    if not m:
        return value,None
    u=m.group(3)+("?" + p.query if p.query else "")
    return u,{"replay_timestamp":m.group(1),"modifier":m.group(2)}

class References(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.refs=[]
        self.base=None
        self.anchors=[]
        self.text=""
        self.literal_scanner = LiteralScanner(channel="html_visible_text")
        self.literals = []
        self.visible_parts = []
        self.visible_offset = 0
        self.visible_nodes = []
        self.hidden_depth = 0
        self.element_visibility = []
        self.suppressed_boundaries = []
        self.text_node = 0
        self.ignored_characters = 0

    def _visible(self, data):
        if not data or self.hidden_depth:
            return
        start = self.visible_offset
        self.visible_offset += len(data)
        self.visible_parts.append(data)
        if self.visible_nodes and self.visible_nodes[-1][3] == self.text_node:
            a, _, position, serial = self.visible_nodes[-1]
            self.visible_nodes[-1] = (a, self.visible_offset, position, serial)
        else:
            self.visible_nodes.append((start, self.visible_offset, list(self.getpos()), self.text_node))
        self.literals.extend(self.literal_scanner.feed(data))

    def drain_literals(self):
        rows, self.literals = self.literals, []
        for row in rows:
            item = row["extraction"]
            crossed = [offset for offset in self.suppressed_boundaries
                       if item["character_start"] < offset < item["character_end"]]
            if crossed:
                # Omitting a hidden subtree must not turn its two neighbouring
                # character fragments into a new accepted hostname. Keep the
                # visible offsets and both source text-node locations as QA.
                self.literal_scanner.counts[item["status"]] -= 1
                self.literal_scanner.counts["ambiguous"] += 1
                item["status"] = "ambiguous"
                item["suppressed_boundaries"] = crossed
                row["reason"] = "ambiguous_literal_hidden_boundary"
                for key in ("hostname", "original_url", "kind"):
                    row.pop(key, None)
            item["text_nodes"] = [
                {"visible_start": max(a, item["character_start"]),
                 "visible_end": min(b, item["character_end"]), "html_position": pos}
                for a, b, pos, _ in self.visible_nodes
                if a < item["character_end"] and b > item["character_start"]]
            row["position"][0] = "visible_character"
            row["reference_role"] = "visible_text"
        floor = self.literal_scanner.base
        self.visible_nodes = [node for node in self.visible_nodes if node[1] >= floor]
        self.suppressed_boundaries = [offset for offset in self.suppressed_boundaries if offset >= floor]
        return rows

    def take_visible_text(self):
        value = "".join(self.visible_parts)
        self.visible_parts.clear()
        return value

    def close(self):
        super().close()
        self.literals.extend(self.literal_scanner.finish())

    def handle_starttag(self,tag,attrs):
        self.text_node += 1
        a=dict(attrs)
        own_hidden = tag in ("script", "style", "template") or "hidden" in a
        if tag not in _VOID_TAGS:
            self.element_visibility.append((tag, own_hidden))
            self.hidden_depth += own_hidden
        if tag == "br" and not own_hidden:
            self._visible("\n")
        elif not own_hidden and tag in ("address", "article", "aside", "blockquote", "div", "dl", "dt", "dd",
                     "footer", "form", "h1", "h2", "h3", "h4", "h5", "h6", "header", "hr",
                     "li", "main", "nav", "ol", "p", "pre", "section", "table", "td", "th", "tr", "ul"):
            self._visible("\n\n")
        if tag=="base" and self.base is None and a.get("href"):
            self.base=a["href"]
        if tag=="a" and self.anchors:
            self.anchors.clear()
        for attr in ATTRS.get(tag,()):
            if a.get(attr):
                r={"tag":tag,"attribute":attr,"raw_reference":a[attr],
                   "position":list(self.getpos()),"anchor_text":"",
                   "context_before":self.text[-200:]}
                self.refs.append(r)
                if tag=="a" and attr=="href":
                    self.anchors.append(r)
        if tag in ("img","source") and a.get("srcset") and "data:" not in a["srcset"].lower():
            for part in a["srcset"].split(","):
                p=part.strip().split()
                if p:
                    self.refs.append({"tag":tag,"attribute":"srcset","raw_reference":p[0],
                        "position":list(self.getpos()),"anchor_text":"","context_before":self.text[-200:]})
    def handle_endtag(self,tag):
        self.text_node += 1
        was_hidden = bool(self.hidden_depth)
        for index in range(len(self.element_visibility) - 1, -1, -1):
            if self.element_visibility[index][0] == tag:
                self.hidden_depth -= sum(hidden for _, hidden in self.element_visibility[index:])
                del self.element_visibility[index:]
                break
        if not was_hidden and tag in ("div", "p", "li", "td", "th", "tr", "h1", "h2", "h3", "h4", "h5", "h6",
                     "pre", "section", "article", "header", "footer", "blockquote", "title"):
            self._visible("\n\n")
        if tag=="a":
            self.anchors.clear()
    def handle_data(self,data):
        self._visible(data)
        if self.hidden_depth:
            self.ignored_characters += len(data)
            if data and (not self.suppressed_boundaries or self.suppressed_boundaries[-1] != self.visible_offset):
                self.suppressed_boundaries.append(self.visible_offset)
            return
        self.text=(self.text+data)[-400:]
        for r in self.anchors:
            r["anchor_text"]=(r["anchor_text"]+data)[:500]

def html_clues(body, source_url, year, loc, *, replay_provider=None, replay_url=None):
    clean_url(source_url)
    p=References()
    p.feed(body)
    p.close()
    yield from resolved_html_clues(p, source_url, year, loc, replay_provider=replay_provider, replay_url=replay_url)


def resolved_html_clues(p, source_url, year, loc, *, replay_provider=None, replay_url=None):
    """Resolve References from a completed HTML pass (including its first base href)."""
    base=source_url
    if p.base:
        try:
            b,_=unwrap(p.base,replay_provider,replay_url)
            base=clean_url(urljoin(source_url,b))
        except ValueError:
            pass
    for r in p.refs:
        raw=r["raw_reference"].strip()
        if not raw or raw.startswith("#"):
            continue
        try:
            value,rewrite=unwrap(raw,replay_provider,replay_url)
            resolved=urljoin(base,value)
            # Unrecognized replay UI and same archive URLs in replay context
            # are not promoted into candidate hosts.
            if replay_provider and urlsplit(resolved).hostname==REPLAY.get(replay_provider):
                continue
            role="navigation" if r["tag"] in ("a","area") else "embedded_or_form"
            yield clue(resolved,year,"html_reference",loc,source_original_url=source_url,
                       source_observed_year=year,reference_role=role,rewrite=rewrite,**r)
        except (ValueError,TypeError):
            continue
    for literal in p.drain_literals():
        row = observation(literal, year, loc)
        if row is not None:
            yield {**row, "source_original_url": source_url, "source_observed_year": year,
                   "year_evidence_for_target": False}


def decode_body(b, charset=None):
    return decode_bytes(b, charset)


def message_clues(raw, loc):
    msg=BytesParser(policy=policy.default).parsebytes(raw)
    date=msg.get("Date")
    year=None
    try:
        dt=parsedate_to_datetime(str(date))
        if dt.tzinfo is not None:
            year=dt.year
    except (ValueError,TypeError,OverflowError):
        pass
    mid=str(msg.get("Message-ID") or "")[:512]
    metadata={"message_id":mid,"date_header":str(date or "")[:256],
              "date_semantics":"message_date_header_not_capture"}
    for _,addr in getaddresses([str(msg.get("From",""))]):
        if "@" in addr:
            try:
                h=host(addr.rsplit("@",1)[-1])
            except ValueError:
                continue
            yield {"hostname":h,"original_url":None,"observed_year":year,
                   "kind":"email_domain_hint","locator":loc,**metadata}
    for part in msg.walk():
        if part.get_content_disposition()=="attachment" or part.get_content_type() not in ("text/plain","text/html"):
            continue
        b=part.get_payload(decode=True)
        if not isinstance(b,bytes): continue
        for c in text_clues(decode_body(b,part.get_content_charset()),year,loc):
            yield {**c,**metadata}

def mbox_messages(f, member, *, deja=False):
    # Deja exports have numeric From IDs and unescaped body From lines.
    separator=re.compile(rb"^From -?[0-9]+\s*$") if deja else re.compile(
        rb"^From \S+ (?:Mon|Tue|Wed|Thu|Fri|Sat|Sun) ")
    chunks=[]; size=0; n=0; oversized=False
    for line in f:
        if separator.match(line):
            if n or chunks or oversized:
                if oversized:
                    yield (f"{member}:message:{n}",None)
                elif chunks:
                    yield (f"{member}:message:{n}",b"".join(chunks))
            n+=1; chunks=[]; size=0; oversized=False
            continue
        size+=len(line)
        if size>MAX_BODY:
            oversized=True; chunks=[]
        elif not oversized:
            chunks.append(line)
    if chunks or oversized:
        yield (f"{member}:message:{n}",None if oversized else b"".join(chunks))

def page_rows(path, fmt, *, stream=None):
    if fmt=="webkb-tar":
        from io import BytesIO
        with tarfile.open(path if stream is None else None, "r|*", fileobj=stream) as tf:
            for member in tf:
                if not member.isfile() or member.size>MAX_BODY:
                    continue
                encoded=member.name.rsplit("/",1)[-1]
                url=encoded.replace("^","/")
                try:
                    clean_url(url)
                except ValueError:
                    continue
                f=tf.extractfile(member)
                if f is None: continue
                raw_page=f.read(MAX_BODY+1)
                # Use the metadata index's exact bounded header check. The
                # email parser can recover a Date from malformed input even
                # when the required header/body separator was never present.
                _, header_issues = read_header_block(BytesIO(raw_page))
                msg=BytesParser(policy=policy.default).parsebytes(raw_page)
                body=msg.get_payload(decode=True)
                if not isinstance(body,bytes): continue
                dates = [value for name,value in msg.raw_items() if name.lower()=="date"]
                modified = [value for name,value in msg.raw_items() if name.lower()=="last-modified"]
                raw_time = {"source_kind":"webkb", "original_url":url,
                            "collection_year":1997,
                            "header_complete":not header_issues,
                            "http_date":str(dates[0]) if len(dates)==1 else ([str(v) for v in dates] or None),
                            "last_modified":str(modified[0]) if len(modified)==1 else ([str(v) for v in modified] or None)}
                temporal = temporal_claims(raw_time)
                year = temporal["observation_year"] or temporal["clue_year"]
                yield {"url":url,"year":year,"locator":member.name,
                       "html":decode_body(body,msg.get_content_charset()),
                       "date_semantics":"original_http_date" if temporal["observation_year"] else "CMU_collection_month_1997_01_context_only",
                       "temporal":temporal,"time_envelope":raw_time}
    elif fmt in ("warc", "arc"):
        from warcio.archiveiterator import ArchiveIterator
        with opened(path, "rb", stream=stream) as f:
            for n,rec in enumerate(ArchiveIterator(f),1):
                if rec.rec_type!="response" or rec.http_headers is None: continue
                is_arc = rec.format == "arc"
                # Read native ARC headers directly. arc2warc would generate a
                # fresh UUID on every parse, which is not original evidence.
                url=header_value(rec.rec_headers.headers,"uri" if is_arc else "WARC-Target-URI")
                date=header_value(rec.rec_headers.headers,"archive-date" if is_arc else "WARC-Date")
                try:
                    clean_url(url)
                except (ValueError,AttributeError,TypeError): continue
                raw_time = {"source_kind":"arc" if is_arc else "warc",
                            "record_type":rec.rec_type if is_arc else header_value(rec.rec_headers.headers,"WARC-Type"),
                            "original_url":url,"archive_date" if is_arc else "warc_date":date,
                            "http_date":header_value(rec.http_headers.headers,"Date"),
                            "last_modified":header_value(rec.http_headers.headers,"Last-Modified"),
                            "referred_payload_date":header_value(rec.rec_headers.headers,"WARC-Refers-To-Date")}
                if is_arc:
                    try:
                        year = timestamp_year(date)
                    except (ValueError, TypeError):
                        year = None
                    temporal = None
                else:
                    temporal = temporal_claims(raw_time)
                    year = temporal["observation_year"]
                if "html" not in (rec.http_headers.get_header("Content-Type") or "").lower():
                    continue
                body=rec.content_stream().read(MAX_BODY+1)
                if len(body)>MAX_BODY: continue
                yield {"url":url,"year":year,"locator":f"record:{n}",
                       "html":decode_body(body),"capture_date":date,
                       "date_semantics":"ARC-archive-date" if is_arc else "WARC-Date",
                       "record_id":None if is_arc else rec.rec_headers.get_header("WARC-Record-ID"),
                       "capture_status":rec.http_headers.get_statuscode(),
                       "temporal":temporal,"time_envelope":raw_time}
    else:
        with opened(path, "rt", stream=stream, encoding="utf-8") as f:
            for n,line in enumerate(f,1):
                if not line.strip(): continue
                r=json.loads(line)
                y=r.get("observed_year")
                if y is not None and (type(y) is not int or not 1<=y<=9999):
                    raise ValueError(f"invalid observed year at row {n}")
                yield {"url":r["source_original_url"],"year":y,"locator":r.get("locator",f"line:{n}"),
                       "html":r["html"],"date_semantics":r.get("date_semantics","declared_observation"),
                       "replay_provider":r.get("replay_provider"),"replay_url":r.get("replay_url"),
                       "temporal":r.get("temporal"),"time_envelope":r.get("time_envelope")}

def extract(path:Path,fmt:str, *, stream=None):
    if fmt in ("mbox","usenet-zip"):
        def process(f,name,deja):
            for loc,b in mbox_messages(f,name,deja=deja):
                if b is None:
                    yield None,f"oversized message: {loc}"
                else:
                    try:
                        for row in message_clues(b,loc): yield row,None
                    except (ValueError,TypeError,UnicodeError) as exc:
                        yield None,f"message parse: {loc}: {type(exc).__name__}"
        if fmt=="mbox":
            with opened(path, "rb", stream=stream) as f:
                yield from process(f,"mbox",False)
        else:
            if stream is not None:
                raise ValueError("ZIP extraction requires a complete seekable original")
            with zipfile.ZipFile(path) as z:
                for member in z.infolist():
                    if member.is_dir() or not member.filename.lower().endswith((".mbox",".txt")): continue
                    with z.open(member) as f:
                        yield from process(f,member.filename,True)
    elif fmt in ("webkb-tar","pages-jsonl","warc","arc"):
        for p in page_rows(path,fmt, stream=stream):
            try:
                detail={k:p[k] for k in ("capture_date","record_id","capture_status","temporal","time_envelope") if p.get(k) is not None}
                yield clue(p["url"],p["year"],"source_page_hint",p["locator"],
                           date_semantics=p["date_semantics"],**detail),None
                for row in html_clues(p["html"],p["url"],p["year"],p["locator"],
                        replay_provider=p.get("replay_provider"),replay_url=p.get("replay_url")):
                    row["source_date_semantics"] = p["date_semantics"]
                    row["year_evidence_for_target"] = False
                    yield row,None
            except (ValueError,TypeError) as exc:
                yield None,f"page {p['locator']}: {exc}"
    elif fmt=="jisc":
        with opened(path, "rt", stream=stream, encoding="utf-8") as f:
            for n,line in enumerate(f,1):
                try:
                    key,count=line.strip().split("\t")
                    y,s,t=key.split("|")
                    year=int(y); count=int(count)
                    if not 1996<=year<=2010 or count<1: raise ValueError("invalid JISC row")
                    # A row is one directed graph relationship: validate both
                    # exact hosts before emitting either endpoint. JISC counts
                    # linking URLs, and its year belongs to the source crawl;
                    # neither field describes a target HTTP response.
                    s,t=host(s),host(t)
                    for role,h in (("source",s),("target",t)):
                        yield {"hostname":h,"original_url":None,"observed_year":year,
                               "kind":"jisc_"+role+"_hint","locator":f"line:{n}",
                               "source_hostname":s,"target_hostname":t,"link_count":count,
                               "link_count_unit":"linking_urls","graph_role":role,
                               "graph_crawl_year":year,
                               "date_semantics":"source_capture_year"},None
                except ValueError as exc:
                    yield None,f"JISC line {n}: {exc}"
    elif fmt=="dmoz-rdf":
        # Clear completed elements so the RDF need not be held in memory.
        with opened(path, "rb", stream=stream) as f:
            stack=[]; n=0
            for event,e in ET.iterparse(f,events=("start","end")):
                if event=="start":
                    stack.append(e); continue
                if e.tag.split("}")[-1]=="ExternalPage":
                    n+=1
                    url=next((v for k,v in e.attrib.items() if k.split("}")[-1]=="about"),None)
                    if url:
                        try: yield clue(url,None,"directory_url_undated",f"ExternalPage:{n}"),None
                        except ValueError as exc: yield None,str(exc)
                stack.pop()
                if stack: stack[-1].remove(e)
                e.clear()
    elif fmt=="text-jsonl":
        with opened(path, "rt", stream=stream, encoding="utf-8") as f:
            for n,line in enumerate(f,1):
                if not line.strip(): continue
                r=json.loads(line); y=r.get("observed_year")
                if y is not None and (type(y) is not int or not 1<=y<=9999):
                    raise ValueError(f"invalid date at {n}")
                for row in text_clues(r["text"],y,r.get("locator",f"line:{n}")):
                    yield row,None
    else:
        raise ValueError("unsupported extraction format")
