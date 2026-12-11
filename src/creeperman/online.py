"""Provider-bound online operations; one HTTP attempt per validated target.

Uses documented public interfaces, no live-site fetching, no redirects or
browser execution. Every result is pending qualification. Same provider
worker/state must cover lookup, replay, search, metadata and retries.
"""
from __future__ import annotations
import base64
import hashlib
import json
import re
import time
from html.parser import HTMLParser
from http.client import HTTPException
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode, urlsplit
from urllib.request import Request
from pathlib import Path
from .cdx import Collector, QUERY_SCOPE, LEGACY_QUERY_SCOPE, query_params, interpret, read_archive_response
from .core import YEARS, ALL, bit, host, timestamp_year, url_host, canonical
from .extract import clean_url, html_clues, decode_body
from .payloads import replay_body
from .temporal import transform as temporal_claims

PROVIDERS=("ia","arquivo")
ACTIONS={"ia":{"lookup","replay","metadata"},"arquivo":{"lookup","replay","search"}}
ORIGINS={"ia":"https://web.archive.org","arquivo":"https://arquivo.pt"}
MAX_RESPONSE=8*1024*1024
# These limits apply only to optional title diagnostics, never body extraction.
TITLE_DIAGNOSTIC_LIMIT=100_000
TITLE_DIAGNOSTIC_CHUNK=4096
ITEM=re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,199}\Z")
SAFE_HEADERS={"content-type","content-encoding","content-length","memento-datetime",
              "link","location","content-location","retry-after","x-archive-src",
              "x-archive-orig-content-type","x-archive-orig-date",
              "x-archive-orig-content-encoding","x-archive-orig-status",
              "x-archive-orig-last-modified"}

def response_headers(headers):
    """Keep ambiguous date headers; Link may legally span several fields."""
    out={}
    for key,value in headers.items():
        key=key.lower()
        if key not in SAFE_HEADERS:continue
        if key in out and key in {"memento-datetime","x-archive-orig-date","x-archive-orig-last-modified"}:
            out[key]=([*out[key],value] if isinstance(out[key],list) else [out[key],value])
        elif key=="link" and key in out:
            out[key]+=", "+value
        else:out[key]=value
    return out

def capture_row(row):
    h=host(row["hostname"])
    u=clean_url(row["original"])
    ts=row["timestamp"]
    y=timestamp_year(ts)
    if h!=row["hostname"] or url_host(u)!=h or y not in YEARS:
        raise ValueError("capture identity/year mismatch")
    return h,u,ts,y

def source_pointer(value):
    if not isinstance(value,str) or "/" not in value: return None
    item,file=value.split("/",1)
    if not ITEM.fullmatch(item) or not file or len(file)>4096 or any(x in file.split("/") for x in ("..",".")):
        return None
    return {"item":item,"file":file,"raw":value}

def request_spec(provider,action,row,*,query_scope=QUERY_SCOPE):
    if action not in ACTIONS.get(provider,set()): raise ValueError("unsupported provider/action")
    if action=="lookup":
        if row.get("original_url"):clean_url(row["original_url"])
        params=query_params(row, query_scope=query_scope)
        if row.get("same_host"):
            params["url"]="http://"+row["hostname"]+"/"
            params["matchType"]="host"
        if provider=="ia":
            return ORIGINS[provider]+"/cdx/search/cdx",params
        # Arquivo uses pywb field names and newline-delimited JSON.
        params.pop("showResumeKey",None)
        params.pop("gzip",None)
        params.pop("fl",None)
        # pywb uses explicit regex filters and different field names. Keep
        # exact-host/year scope, translating only the requested predicates.
        if query_scope==LEGACY_QUERY_SCOPE:
            params["filter"]=["status:200","mime:text/html"]
        else:
            fields={"original":"url", "statuscode":"status", "mimetype":"mime"}
            params["filter"]=["~"+fields.get(name,name)+":"+pattern
                              for name,pattern in (value.split(":",1) for value in params["filter"])]
        return ORIGINS[provider]+"/wayback/cdx",params
    if action=="replay":
        _,u,ts,_=capture_row(row)
        # The original URL is nested inside a fixed archive path; do not follow
        # redirects or use a returned URI as the next request.
        prefix="/web/" if provider=="ia" else "/noFrame/replay/"
        return ORIGINS[provider]+prefix+ts+"id_/"+quote(u,safe=":/?&=%+;,@!$'()*[]~-._"),{}
    if action=="metadata":
        item=row["item"]
        if not ITEM.fullmatch(item): raise ValueError("invalid item identifier")
        if not isinstance(row.get("files"),list) or not row["files"] or len(row["files"])>500:
            raise ValueError("explicit finite file candidates required")
        return "https://archive.org/metadata/"+quote(item,safe=""),{}
    q=row["query"]
    if not isinstance(q,str) or not 1<=len(q)<=200 or "://" in q or any(ord(c)<32 for c in q):
        raise ValueError("invalid historical text query")
    return ORIGINS[provider]+"/textsearch",{"q":q,"from":"19960101000000",
        "to":"20011231235959","maxItems":25,"dedupValue":3,
        "fields":"title,originalURL,tstamp,collection,digest,linkToArchive,linkToOriginalFile"}

def validate_rows(provider,action,rows):
    if not 1<=len(rows)<=50:
        raise ValueError("online batch requires 1..50 operations")
    seen=set()
    for row in rows:
        request_spec(provider,action,row)
        if action=="lookup": key=(row["hostname"],row["target_mask"],bool(row.get("same_host")))
        elif action=="replay": key=capture_row(row)[:3]
        elif action=="search": key=row["query"].strip().casefold()
        else: key=row["item"]
        if key in seen: raise ValueError("duplicate online operation")
        seen.add(key)

class ArchiveCollector(Collector):
    def __init__(self,state,interval,agent,provider):
        super().__init__(state,interval,agent,provider=provider)

    def fetch(self,url,params):
        p=urlsplit(url)
        expected={"web.archive.org","archive.org"} if self.provider=="ia" else {"arquivo.pt"}
        if p.scheme!="https" or p.netloc not in expected:
            raise ValueError("outside fixed provider endpoints")
        if not self.reserve():
            return {"state":"provider_cooldown","requests":0,"retry_at":self.next_request_at()},None
        if params: url+="?"+urlencode(params,doseq=True)
        req=Request(url,headers={"User-Agent":self.agent,"Accept-Encoding":"identity"})
        try:
            with self.opener.open(req,timeout=30) as r:
                meta, body = read_archive_response(r, MAX_RESPONSE)
                return {**meta, "requested_url":url, "retrieved_at":datetime.now(timezone.utc).isoformat(),
                        "headers":response_headers(r.headers)}, body
        except HTTPError as e:
            with e:
                h=response_headers(e.headers)
                if e.code in (429,503): self.cooldown(h.get("retry-after"))
                meta, body = read_archive_response(e, MAX_RESPONSE)
                return {**meta, "requested_url":url, "retrieved_at":datetime.now(timezone.utc).isoformat(),
                        "headers":h}, body
        except (HTTPException,URLError,TimeoutError,OSError) as e:
            return {"state":"transient_failure","requests":1,"error_type":type(e).__name__,
                    "requested_url":url,"retrieved_at":datetime.now(timezone.utc).isoformat()},None

def lookup_result(provider,row,body,meta,*,query_scope=QUERY_SCOPE):
    if query_scope not in (QUERY_SCOPE, LEGACY_QUERY_SCOPE):
        raise ValueError("unsupported CDX query scope")
    if provider=="ia":
        return interpret(row,body,meta,query_scope=query_scope)
    result={"hostname":row["hostname"],"target_mask":row["target_mask"],"witness_mask":0,
            "potential_witnesses":[],"query_scope_complete":False,
            "qualification":"not_evaluated",**meta}
    if meta["state"]!="received": return result
    if meta.get("truncated"):
        result["state"]="possibly_truncated";return result
    try:
        for line in body.splitlines():
            if not line.strip(): continue
            v=json.loads(line)
            ts,u=v["timestamp"],v["url"]
            y=timestamp_year(ts)
            # Minimal pywb indexes and revisit rows can omit these fields.
            # Keep their absence explicit instead of rejecting the whole page.
            missing=[name for name in ("status","mime") if name not in v]
            if query_scope==LEGACY_QUERY_SCOPE and missing:
                raise ValueError("legacy CDX status or MIME missing")
            status,mime=v.get("status","-"),v.get("mime","-")
            if type(status) not in (str,int) or not isinstance(mime,str):
                raise ValueError("invalid CDX status or MIME")
            if url_host(u)!=row["hostname"] or not bit(y)&row["target_mask"]: continue
            if query_scope==LEGACY_QUERY_SCOPE and (str(status)!="200" or mime!="text/html"): continue
            result["potential_witnesses"].append({"timestamp":ts,"original":u,
                "statuscode":"200" if query_scope==LEGACY_QUERY_SCOPE else status,
                "mimetype":mime,"digest":v.get("digest"),"filename":v.get("filename"),
                "offset":v.get("offset"),"length":v.get("length"),
                "source_collection":v.get("source-coll"),
                **({"missing_index_fields":missing} if missing else {})})
            result["witness_mask"]|=bit(y)
        result["state"]="potential_witness" if result["witness_mask"] else "unresolved_no_match"
    except (ValueError,TypeError,KeyError,AttributeError):
        result["state"]="invalid_response"
        result["potential_witnesses"]=[];result["witness_mask"]=0
    return result

def original_link(header):
    if not isinstance(header,str):return None
    originals=set()
    for m in re.finditer(r'<([^>]+)>\s*;\s*([^<]+)',header or ""):
        relation=re.search(r'\brel\s*=\s*(?:"([^"]+)"|([^\s;,]+))',m.group(2),re.I)
        if relation and "original" in (relation.group(1) or relation.group(2)).lower().split():
            originals.add(m.group(1))
    return next(iter(originals)) if len(originals)==1 else None

_SOFT_ERROR_TITLE = re.compile(
    r"(?:(?:http\s+)?(?:error\s+)?404(?:\s*[-:]\s*|\s+)(?:file\s+|page\s+)?not found"
    r"|(?:oops[.!]\s+)?(?:file|page) not found)[.!]?", re.I)


class _ReplayTitle(HTMLParser):
    """Read a document title, excluding comments and embedded content."""
    EMBEDDED = frozenset({"script", "style", "template", "noscript", "svg", "math"})

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.hidden = []
        self.in_title = False
        self.complete = False
        self.head_closed = False
        self.parts = []

    def handle_starttag(self, tag, attrs):
        if self.complete or self.head_closed:
            return
        if tag in self.EMBEDDED:
            self.hidden.append(tag)
        elif not self.hidden and tag == "title":
            self.in_title = True

    def handle_endtag(self, tag):
        if self.complete or self.head_closed:
            return
        if self.hidden:
            if self.hidden[-1] == tag:
                self.hidden.pop()
        elif tag == "title" and self.in_title:
            self.in_title = False
            self.complete = True
        elif tag == "head":
            self.in_title = False
            self.head_closed = True

    def handle_data(self, data):
        if self.in_title and not self.hidden and not self.complete:
            self.parts.append(data)


def replay_result(provider,row,body,meta):
    h,u,ts,y=capture_row(row)
    r={"hostname":h,"original":u,"requested_timestamp":ts,"year":y,
       "archive_digest":row.get("digest"),"qualification":"review_required",**meta}
    if meta["state"]!="received": return r
    if meta.get("truncated"):
        r["state"]="possibly_truncated";return r
    headers=meta.get("headers",{})
    raw_time = {"source_kind":"replay", "original_url":original_link(headers.get("link")),
                "requested_timestamp":ts,"cdx_timestamp":ts,
                "memento_datetime":headers.get("memento-datetime"),
                "http_date":headers.get("x-archive-orig-date"),
                "last_modified":headers.get("x-archive-orig-last-modified"),
                "retrieved_at":meta.get("retrieved_at")}
    # Retain typed diagnostics even for an identity/time mismatch. The existing
    # replay qualification checks below remain authoritative for this adapter.
    r.update(temporal=temporal_claims(raw_time),time_envelope=raw_time)
    try:
        dt=parsedate_to_datetime(headers["memento-datetime"])
        if dt.tzinfo is None:raise ValueError("missing timestamp timezone")
        actual=dt.astimezone(timezone.utc).strftime("%Y%m%d%H%M%S")
        actual_url=original_link(headers.get("link"))
        if actual!=ts or clean_url(actual_url)!=u:
            raise ValueError("replay identity/time differs")
    except (KeyError,TypeError,ValueError,AttributeError,OverflowError):
        r["state"]="replay_identity_unresolved";return r
    if not isinstance(body, bytes) or not body.strip():
        r["state"]="invalid_response";return r
    r.update(actual_timestamp=actual,actual_original=actual_url,
             body_sha256=hashlib.sha256(body).hexdigest())
    if provider=="ia":
        r["source_pointer"]=source_pointer(headers.get("x-archive-src"))
    digest=row.get("digest")
    if isinstance(digest,str) and re.fullmatch(r"[A-Z2-7]{32}",digest):
        r["archive_digest_matches_received_body"]=(base64.b32encode(hashlib.sha1(body).digest()).decode()==digest)
    if headers.get("content-encoding","identity").lower() not in ("","identity"):
        r["state"]="replay_encoded_body_review";return r
    ctype=headers.get("content-type","").split(";",1)[0].strip().lower()
    if ctype not in {"text/html","application/xhtml+xml"}:
        r["state"]="replay_non_html_review";return r
    text=decode_body(body)
    parser = _ReplayTitle()
    try:
        for offset in range(0, min(len(text), TITLE_DIAGNOSTIC_LIMIT), TITLE_DIAGNOSTIC_CHUNK):
            parser.feed(text[offset:min(offset + TITLE_DIAGNOSTIC_CHUNK, TITLE_DIAGNOSTIC_LIMIT)])
            if parser.complete or parser.head_closed:
                break
        parser.close()
        title = "".join(parser.parts) if parser.complete else ""
        if len(text) > TITLE_DIAGNOSTIC_LIMIT and not (parser.complete or parser.head_closed):
            r["content_diagnostics"] = [{"code": "title_scan_limit"}]
    except (AssertionError, ValueError) as exc:
        title = ""
        r["content_diagnostics"] = [{"code": "title_parse_failed", "error_type": type(exc).__name__}]
    r["title_hint"]=title[:300]
    r["quality_flags"]=[]
    if title and _SOFT_ERROR_TITLE.fullmatch(" ".join(title.split())):
        r["quality_flags"].append("soft_http_error")
    if re.search(r"domain (?:for sale|has expired)|buy this domain|apache.*test page|future home of",text[:100000],re.I):
        r["quality_flags"].append("possible_placeholder_or_parking")
    r["state"]="replay_review"
    return r

def search_result(row,body,meta):
    r={"query":row["query"],"observations":[],"qualification":"not_evaluated",**meta}
    if meta["state"]!="received": return r
    if meta.get("truncated"):
        r["state"]="possibly_truncated";return r
    try:
        items=json.loads(body)["response_items"]
        if not isinstance(items,list): raise ValueError("expected an array of search results")
        for i,v in enumerate(items):
            y=timestamp_year(v["tstamp"]);u=clean_url(v["originalURL"])
            if y not in YEARS:continue
            r["observations"].append({"hostname":url_host(u),"original_url":u,"observed_year":y,
                "kind":"historical_fulltext_hit","locator":f"result:{i}","capture_timestamp":v["tstamp"],
                "title":str(v.get("title",""))[:500],"collection":v.get("collection")})
        r["state"]="search_hits" if r["observations"] else "unresolved_no_match"
    except (ValueError,TypeError,KeyError,AttributeError):
        r["state"]="invalid_response";r["observations"]=[]
    return r

def metadata_result(row,body,meta):
    r={"item":row["item"],"requested_files":row["files"],"qualification":"not_evaluated",**meta}
    if meta["state"]!="received":return r
    if meta.get("truncated"):
        r["state"]="possibly_truncated";return r
    try:
        v=json.loads(body);m=v["metadata"]
        if m.get("identifier")!=row["item"]:raise ValueError("metadata identifier mismatch")
        names={x.get("name"):x for x in v["files"] if isinstance(x,dict)}
        r["matched_files"]=[{k:names[n].get(k) for k in ("name","size","sha1","format","source")}
                            for n in row["files"] if n in names]
        r["file_inventory"]=[{k:x.get(k) for k in ("name","size","sha1","format","source")}
                             for x in names.values() if isinstance(x.get("name"),str) and
                             x["name"].lower().endswith((".arc",".arc.gz",".warc",".warc.gz",".cdx",".cdx.gz",".cdxj",".cdxj.gz"))][:2000]
        r["collection"]=m.get("collection");r["contributor"]=m.get("contributor")
        r["state"]="source_binding" if r["matched_files"] else "source_binding_unresolved"
    except (ValueError,TypeError,KeyError,AttributeError):r["state"]="invalid_response"
    return r

def interpret_action(provider,action,row,body,meta, *, query_scope=QUERY_SCOPE):
    if action=="lookup":return lookup_result(provider,row,body,meta,query_scope=query_scope)
    if action=="replay":return replay_result(provider,row,body,meta)
    if action=="search":return search_result(row,body,meta)
    return metadata_result(row,body,meta)

def run_online(store,envelope,job,inp,out,collector,progress):
    from collections import Counter
    from .core import jsonl
    from .jobs import job_query_scope
    from tempfile import TemporaryDirectory
    from itertools import islice
    rows=[r for _,r in islice(jsonl(inp),51)]
    provider,action=job["provider"],job["action"]
    scope_args = {"query_scope": job_query_scope(job)} if action == "lookup" else {}
    validate_rows(provider,action,rows)
    if len(rows)!=job["max_requests"] or collector is None or collector.provider!=provider:
        raise ValueError("online job/collector/budget mismatch")
    stats=Counter();stop=False
    with TemporaryDirectory() as t,out.open("wb") as f:
        p=Path(t)
        for n,row in enumerate(rows,1):
            progress("target",n)
            previous=collector.start_target(envelope["job_id"],n)
            if previous and previous.get("record_line")==n:
                r=previous;stats["reused_checkpoint_records"]+=1
            else:
                url,params=request_spec(provider,action,row,**scope_args)
                cached=None
                if action=="replay" and row.get("reuse_payload") is True and not previous:
                    cached=replay_body(collector.state,store,provider,row.get("digest"))
                if cached:
                    local=p/"payload"
                    try:
                        store.materialize(cached["ref"],local)
                        body=local.read_bytes()
                    except FileNotFoundError:
                        cached=None
                    finally:
                        local.unlink(missing_ok=True)
                if cached:
                    h,base,stamp,y=capture_row(row)
                    meta={"state":"cached_payload_discovery","requests":0}
                    r={**meta,"hostname":h,"year":y,"original":base,"requested_timestamp":stamp,
                       "archive_digest":row["digest"],"cached_payload_ref":cached["ref"],
                       "payload_original":cached["original"],"payload_timestamp":cached["timestamp"],
                       "qualification":"not_evaluated"}
                else:
                    meta,body=(previous,None) if previous else (
                        ({"state":"deferred_cooldown","requests":0},None) if stop else collector.fetch(url,params))
                    r=interpret_action(provider,action,row,body,meta,**scope_args)
                r.update(record_line=n,provider=provider,action=action,
                         request_input=row)
                if action == "lookup":
                    r.update(query=params,**scope_args)
                if body is not None and not cached:
                    raw=p/"response";raw.write_bytes(body)
                    r["response_ref"]=store.put(raw)
                if action=="replay" and r["state"] in ("replay_review","cached_payload_discovery"):
                    if not cached:
                        base,stamp=r["actual_original"],r["actual_timestamp"]
                        headers=meta.get("headers",{})
                        original_status=str(headers.get("x-archive-orig-status","200")).split(" ",1)[0]
                        if (r.get("archive_digest_matches_received_body") and meta.get("http_status")==200
                                and original_status=="200" and clean_url(base)==clean_url(row["original"])
                                and headers.get("content-type","").split(";",1)[0].strip().lower()=="text/html"
                                and headers.get("x-archive-orig-content-type","text/html").split(";",1)[0].strip().lower()=="text/html"
                                and headers.get("x-archive-orig-content-encoding","identity").lower() in ("","identity")):
                            replay_body(collector.state,store,provider,row["digest"],verified={
                                "ref":r["response_ref"],"original":base,"timestamp":stamp})
                    links=p/"references.jsonl"
                    count=0
                    with links.open("wb") as l:
                        # id_ returns original HTML. Resolve its root-relative paths
                        # and base element against this capture, including cache hits.
                        for clue in html_clues(decode_body(body),base,r["year"],stamp):
                            clue["year_evidence_for_target"]=False
                            clue["source_date_semantics"]=("requested_capture_context_with_reused_payload" if cached else "returned_capture_context")
                            if cached:
                                clue["date_semantics"]="link resolved against the requested capture URL using a body reused by digest"
                            l.write(canonical(clue));count+=1
                    r["references_ref"]=store.put(links);r["reference_count"]=count
                collector.finish_target(envelope["job_id"],n,r)
                stats["requests"]+=meta["requests"]
            f.write(canonical(r));stats[r["state"]]+=1
            if r["state"] in {"provider_cooldown","rate_limited"} or r.get("http_status")==503:stop=True
    return dict(stats)
