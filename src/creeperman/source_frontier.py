"""Source-object discovery: public catalog metadata and a persistent typed frontier.

No candidate-host probing, email, licensed-file access, or automatic evidence decisions.
Raw catalog responses and local document imports remain in the local SQLite ledger.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import re
import sqlite3
import time
from collections import Counter
from datetime import datetime, timezone
from contextlib import contextmanager
from itertools import groupby, islice
from email.utils import parsedate_to_datetime
from html.parser import HTMLParser
from http.client import HTTPException, IncompleteRead
from pathlib import Path
from urllib.error import URLError
from urllib.parse import quote, urlencode, urljoin, urlsplit, unquote, parse_qs
from urllib.request import HTTPRedirectHandler
import xml.etree.ElementTree as ET

from . import archive_derivatives, catalog_flow, catalog_relevance, source_candidates, source_payloads, source_retirement, source_scheduler_stats
from .core import canonical, jsonl
from . import source_bulk_inventory
from .locking import collector_lock
from .source_precheck import bind_inventory, emit_precheck, new_output, write_precheck

SCHEMA = "source-frontier-v1"
PROVIDERS = ("crossref", "datacite", "zenodo", "ia", "wikipedia", "doi")
DETAIL_PROVIDERS = ("crossref", "datacite", "zenodo", "ia", "doi")
ROWS = 20
MAX_BYTES = 8 * 1024 * 1024
DOI = re.compile(r"10\.\d{4,9}/[^\s<>\"?#]+", re.I)
IA_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,199}")
YEARS = re.compile(r"(?<!\d)(199[6-9]|200[01])(?!\d)")
CUES = (
    "web crawl","web archive","web collection","web corpus","web graph","web directory",
    "website directory","web server survey","url list","url inventory","host list",
    "crawl log","site list","link graph","dmoz","open directory project","wayback",
    "webkb","spirit collection","ntcir","internet scout","internet directory","yellow pages",
    "cdx","warc","rdf","web survey","search engine","seed list",
    "archivage du web","annuaire internet","annuaire web","webarchiv","webkatalog",
    "webverzeichnis","archivo web","directorio web","arquivo da web","diretório",
    "ウェブアーカイブ","ウェブ収集","ウェブサイト","网页归档","网站目录",
)
FILE_RE = re.compile(r"\.(?:cdxj?|warc|arc|rdf|xml|jsonl?|ndjson|parquet|csv|tsv|txt|zip|tar|tgz|7z|pdf|mbox|gz|bz2|xz|zst|iso|cdr|bin)(?:$|[?#])", re.I)


def digest(value):
    return hashlib.sha256(canonical(value)).hexdigest()


def utc():
    return datetime.now(timezone.utc).isoformat()


def catalog_lock(db_path, *, wait=True):
    # Coordinate manual and continuous metadata collectors without blocking
    # campaign reservations or offline review throughout a network request.
    return collector_lock(str(db_path) + ".catalog", wait=wait)


def flatten(value):
    if isinstance(value, str):
        return value
    if isinstance(value, list):
        return " ".join(flatten(v) for v in value)
    if isinstance(value, dict):
        return " ".join(flatten(v) for v in value.values())
    return ""


def cue_score(text):
    s = text.casefold()
    # Ordinal ranking, not a probability or an estimated EED.
    return min(12, sum(x in s for x in CUES)) + 3 * bool(YEARS.search(s))


def safe_url(value):
    if not isinstance(value, str) or len(value)>4096 or any(c.isspace() or ord(c)<32 for c in value):
        return None
    try:
        p=urlsplit(value)
        if p.scheme in ("http","https","ftp") and p.hostname and not p.username and not p.password:
            return value
    except ValueError:
        pass
    return None


def normalize_doi(value):
    s = str(value or "").strip()
    for prefix in ("https://doi.org/","http://doi.org/","http://dx.doi.org/","doi:"):
        if s.lower().startswith(prefix):
            s = unquote(s[len(prefix):])
            break
    return s.lower() if len(s)<=512 and DOI.fullmatch(s) and not any(x in (".","..") for x in s.split("/")) else None


def spec(provider, action, key, page=1, *, revisit=None, cursor=None, retry=None, bulk_offset=None):
    if provider not in PROVIDERS or action not in ("search","detail"):
        raise ValueError("unsupported catalog operation")
    if not isinstance(key,str) or not key.strip() or len(key)>512 or any(ord(c)<32 for c in key):
        raise ValueError("invalid public metadata key")
    key=key.strip()
    if provider=="wikipedia" and action!="search":
        raise ValueError("Wikipedia uses bounded revision searches")
    if provider == "doi" and action != "detail":
        raise ValueError("DOI registration agency resolution needs an observed DOI")
    if action=="detail":
        if provider in ("crossref","datacite","doi"):
            key=normalize_doi(key)
            if not key:raise ValueError("detail needs DOI")
        elif provider=="ia" and not IA_ID.fullmatch(key):
            raise ValueError("invalid IA identifier")
        elif provider=="zenodo" and not re.fullmatch(r"\d{1,16}",key):
            raise ValueError("invalid Zenodo record ID")
        page=1
    if type(page) is not int or page < 1:
        raise ValueError("invalid page")
    task = {"provider":provider,"action":action,"key":key,"page":page}
    bulk = source_bulk_inventory.is_bulk(task)
    if key.startswith(source_bulk_inventory.PREFIX) and not bulk:
        raise ValueError("invalid IA bulk inventory scope")
    if bulk_offset is not None:
        if bulk_offset is not True or not bulk or cursor is not None or page > source_bulk_inventory.OFFSET_TOTAL_LIMIT // source_bulk_inventory.COUNT:
            raise ValueError("invalid IA inventory fallback page")
        task["bulk_offset"] = True
    elif bulk and ((page == 1) != (cursor is None)):
        raise ValueError("IA inventory requires a native cursor after its first page")
    if cursor is not None:
        if (action != "search" or (provider not in ("crossref", "datacite") and not bulk) or
                not isinstance(cursor, str) or not cursor or len(cursor) > 32768 or
                any(ord(c) < 32 for c in cursor)):
            raise ValueError("invalid search cursor")
        task["cursor"] = cursor
    if retry is not None:
        if type(retry) is not int or retry < 1:
            raise ValueError("invalid retry number")
        task["retry"] = retry
    if revisit is not None:
        if action != "search" or type(revisit) is not int or revisit < 1:
            raise ValueError("invalid catalog revisit")
        # Only the local attempt identity changes. The provider receives the
        # original query and observations retain their own response digest.
        task["revisit"] = revisit
    return task


def endpoint(task):
    t=spec(**task)
    p,a,k,n=(t[x] for x in ("provider","action","key","page"))
    if source_bulk_inventory.is_bulk(t):
        return source_bulk_inventory.endpoint(t)
    if p=="wikipedia":
        from .wiki_references import endpoint as revision_search
        return revision_search(k,n)
    if p == "doi":
        return "https://doi.org/doiRA/" + quote(k, safe="/")
    bases={"crossref":"https://api.crossref.org/works","datacite":"https://api.datacite.org/dois",
           "zenodo":"https://zenodo.org/api/records","ia":"https://archive.org/advancedsearch.php"}
    if a=="detail":
        if p=="ia": return "https://archive.org/metadata/"+quote(k,safe="")
        return bases[p]+"/"+quote(k,safe="/" if p in ("crossref","datacite") else "")
    if p=="crossref":
        params={"query.bibliographic":k,"rows":ROWS}
        params.update({"cursor": t.get("cursor", "*")} if "cursor" in t or n == 1 else {"offset":(n-1)*ROWS})
    elif p=="datacite":
        params={"query":k,"page[size]":ROWS}
        params.update({"page[cursor]": t.get("cursor", "1")} if "cursor" in t or n == 1 else {"page[number]":n})
    elif p=="zenodo": params={"q":k,"size":ROWS,"page":n}
    else: params={"q":k,"rows":ROWS,"page":n,"output":"json",
                  "fl[]":["identifier","title","description","date","collection","mediatype"]}
    return bases[p]+"?"+urlencode(params,doseq=True)


def route_url(url, *, known_provider=None):
    """Only route documented record identifiers, not arbitrary remote URLs."""
    u=safe_url(url)
    if not u:return []
    p=urlsplit(u); h=p.hostname; path=unquote(p.path)
    if h=="archive.org":
        m=re.match(r"^/(?:details|download|metadata)/([^/]+)(?:/|$)",path)
        if m and IA_ID.fullmatch(m.group(1)): return [spec("ia","detail",m.group(1))]
    if h=="zenodo.org":
        m=re.match(r"^/(?:api/)?records?/(\d+)(?:/|$)",path)
        if m:return [spec("zenodo","detail",m.group(1))]
    if h in ("doi.org","dx.doi.org"):
        d=normalize_doi(path.lstrip("/"))
        if d:
            record = re.fullmatch(r"10\.5281/zenodo\.([0-9]{1,16})", d)
            if record:
                return [spec("zenodo", "detail", record.group(1))]
            # A citation is not evidence of its registration agency. Resolve
            # unknown DOIs once, then follow the returned agency; never probe
            # both registries or infer an agency from an arbitrary prefix.
            return [spec(known_provider if known_provider in ("crossref", "datacite") else "doi", "detail", d)]
    return []


def continuation(task, data, full_page):
    """Persist the server's continuation rather than an artificial page ceiling."""
    if task["action"] != "search":
        return None
    provider = task["provider"]
    token = None
    if source_bulk_inventory.is_bulk(task):
        _, token = source_bulk_inventory.response(task, data)
        if not token:
            return None
        return spec(provider, "search", task["key"], task["page"] + 1,
                    revisit=task.get("revisit"), cursor=None if task.get("bulk_offset") else token,
                    bulk_offset=task.get("bulk_offset"))
    if provider == "crossref":
        message = data["message"]
        if not full_page:
            return None
        token = message.get("next-cursor")
        if "next-cursor" in message and not token:
            return None
    elif provider == "datacite" and "links" in data:
        target = (data.get("links") or {}).get("next")
        if not target:
            return None
        parsed_url = urlsplit(target)
        if parsed_url.scheme != "https" or parsed_url.netloc != "api.datacite.org" or parsed_url.path != "/dois":
            raise ValueError("unexpected DataCite continuation endpoint")
        token = parse_qs(parsed_url.query).get("page[cursor]", [None])[0]
        if token is not None and token == task.get("cursor"):
            return None
    if token is None and not full_page:
        return None
    # A legacy numbered response can still be drained and checkpointed. New
    # Crossref/DataCite searches request cursors from their first page.
    return spec(provider, "search", task["key"], task["page"] + 1,
                revisit=task.get("revisit"), cursor=token)


def resource(kind,identity,*,title="",description="",url=None,**fields):
    s=flatten([title,description,identity,url or ""])
    title, description = flatten(title)[:1000], flatten(description)[:4000]
    if kind in ("dataset_record", "collection_record"):
        hints = archive_derivatives.describe(title, description)
        if hints:
            fields["derivative_hints"] = hints
    record = {"kind":kind,"identity":identity,"title":title,
            "description":description,"url":safe_url(url),
            "year_mentions":sorted({int(y) for y in YEARS.findall(s)}),
            "rank":cue_score(s)+(8 if kind=="file_descriptor" else 0),
            "historical_year_verified":False, "qualification":"not_evaluated",**fields}
    # Derive acquisition hints from actual date roles. Plain links remain small;
    # they must not inherit a containing page's publication/capture year.
    if kind in ("dataset_record", "collection_record", "file_descriptor"):
        from .source_semantics import describe
        semantics = describe(record)
        if semantics["assertions"] and "source_semantics" not in fields:
            record["source_semantics"] = semantics
    return record


def manifest_files(raw):
    fields = ("file_name", "record_id", "doi", "version", "size", "declared_checksum", "declared_sha256",
              "declared_sha1", "declared_md5", "metadata_mtime", "file_role", "original_file", "access_hint",
              "license_hint", "origin_family", "format", "source_role", "source_semantics",
              "date_fields", "dateFields", "temporalCoverage", "temporal_coverage",
              "dcterms:temporal", "startDate", "endDate", "dcat:startDate", "dcat:endDate",
              "metadata_date", "metadata_modified", "datePublished", "publicationYear",
              "temporal_scope", "metadata_locator", "metadata_relation")
    for line, text in enumerate(raw.decode("utf-8-sig").splitlines(), 1):
        if not text.strip():
            continue
        try:
            row = json.loads(text)
        except ValueError as exc:
            raise ValueError(f"invalid file descriptor at line {line}") from exc
        if not isinstance(row, dict):
            raise ValueError(f"expected a file descriptor at line {line}")
        kind = row.get("kind", "file_descriptor")
        url = row.get("url")
        identity = row.get("identity") or url
        if kind not in ("file_descriptor", "file_locator_hint") or not isinstance(identity, str) or not identity.strip():
            raise ValueError(f"invalid file identity or kind at line {line}")
        if url is not None and not safe_url(url):
            raise ValueError(f"invalid file URL at line {line}")
        if "format" in row:
            from .source_formats import declared_parser
            if declared_parser(row["format"]) is None:
                raise ValueError(f"unsupported source parser format at line {line}")
        details = {k: row[k] for k in fields if k in row}
        yield line, resource(kind, identity, url=url, title=row.get("title") or row.get("file_name"),
                             description=row.get("description"), **details)


def catalog_redirect(task, status, headers):
    """Follow an observed Zenodo concept redirect as a separately receipted task.

    Only an exact public record endpoint on the same provider is accepted. No
    record identifier is guessed, and the caller never forwards credentials.
    """
    if task["provider"] != "zenodo" or task["action"] != "detail" or status not in (301, 302, 303, 307, 308):
        return None
    location = headers.get("location")
    if not isinstance(location, str) or not location or any(ord(c) < 32 for c in location):
        return None
    try:
        target = urlsplit(urljoin(endpoint(task), location))
        match = re.fullmatch(r"/api/records/(\d{1,16})", target.path)
        if (target.scheme != "https" or target.hostname != "zenodo.org" or target.port not in (None, 443)
                or target.username is not None or target.password is not None
                or target.query or target.fragment or not match or match[1] == task["key"]):
            return None
        return spec("zenodo", "detail", match[1])
    except ValueError:
        return None


def source_artifact(record):
    """Keep non-source attachments in raw observations, outside the work graph."""
    return source_candidates.source_file_attachment(record)


def parsed(task, data):
    """Parse one actual catalog page. Return resources and bounded expansion proposals.

    Metadata publication dates, file mtimes and years in titles are not capture dates.
    Unknown schema raises rather than treating it as an empty result.
    """
    p,a,k,n=(task[x] for x in ("provider","action","key","page"))
    if p=="wikipedia":
        from .wiki_references import parse as revision_references
        return revision_references(data,n)
    out=[]; children=[]
    def add_task(t, why, rank=0):
        children.append((t,why,int(rank)))
    def add_url(u, why, rank=0, *, record_id=None, relation=None):
        u=safe_url(u)
        if u:
            out.append(resource("locator_hint",u,url=u,description=why,
                                record_id=record_id,metadata_relation=relation))
            for t in route_url(u):add_task(t,why,rank)
    def file_item(record_id, name, url, **kw):
        if not isinstance(name,str) or not name or len(name)>2048:return
        out.append(resource("file_descriptor",record_id+"/"+name,title=name,url=url,
                    record_id=record_id,file_name=name,**kw))
    def doi_edge(d, why, title="", known_provider=None, *, record_id=None, relation=None):
        d=normalize_doi(d)
        if not d:return
        url="https://doi.org/"+d
        out.append(resource("doi_relation",d,title=title,url=url,description=why,
                            record_id=record_id,metadata_relation=relation))
        rs=route_url(url, known_provider=known_provider)
        for i,t in enumerate(rs):add_task(t,why,cue_score(flatten([title,why]))-i)
    if p == "doi":
        if not isinstance(data, list) or len(data) != 1 or normalize_doi(data[0].get("DOI")) != k:
            raise ValueError("DOI registration agency identity mismatch")
        agency = str(data[0].get("RA") or "").casefold()
        out.append(resource("doi_registration", k, url="https://doi.org/" + k,
                            registration_agency=agency or None, resolver_error=data[0].get("status")))
        if agency in ("crossref", "datacite"):
            add_task(spec(agency, "detail", k), "DOI registration agency response", 0)
        return out, children, False
    if p=="ia":
        if a=="search":
            if source_bulk_inventory.is_bulk(task):
                items, _ = source_bulk_inventory.response(task, data)
            else:
                r=data["response"]; items=r["docs"]
            if not isinstance(items,list):raise ValueError("invalid IA docs")
            for d in items:
                ident=d.get("identifier")
                if not isinstance(ident,str) or not IA_ID.fullmatch(ident):continue
                x=resource("collection_record",ident,title=d.get("title",""),description=d.get("description",""),
                           url="https://archive.org/details/"+ident,metadata_date=d.get("date"),collection=d.get("collection"),
                           temporalCoverage=d.get("temporalCoverage"),
                           catalog_record_complete=False,
                           **({"mediatype": d["mediatype"]} if "mediatype" in d else {}))
                if source_bulk_inventory.is_bulk(task) and source_bulk_inventory.matches(x, k):
                    x["bulk_inventory_key"] = k
                out.append(x);add_task(spec(p,"detail",ident),"IA search item identifier",x["rank"])
        else:
            m=data["metadata"]
            if m.get("identifier")!=k:raise ValueError("IA identifier mismatch")
            items=data["files"]
            if not isinstance(items,list):raise ValueError("invalid IA file list")
            out.append(resource("collection_record",k,title=m.get("title",""),description=m.get("description",""),
                     url="https://archive.org/details/"+k,metadata_date=m.get("date"),license_hint=m.get("licenseurl"),
                     temporalCoverage=m.get("temporalCoverage"),
                     collection=m.get("collection"),catalog_record_complete=True,
                     file_descriptors_present=bool(items),
                     **({"mediatype": m["mediatype"]} if "mediatype" in m else {})))
            original_names = {f.get("name") for f in items if isinstance(f, dict)
                              and f.get("source") == "original" and isinstance(f.get("name"), str)}
            for f in items:
                name=f.get("name")
                if not isinstance(name,str):continue
                # URL is a documented locator only; not a successful GET.
                url="https://archive.org/download/"+quote(k,safe="")+"/"+quote(name,safe="/")
                if any(q in ("","..",".") for q in name.split("/")):url=None
                file_item(k,name,url,size=f.get("size"),declared_sha1=f.get("sha1"),declared_md5=f.get("md5"),
                          format=f.get("format"),file_role=f.get("source"),original_file=f.get("original"),metadata_mtime=f.get("mtime"),
                          temporalCoverage=f.get("temporalCoverage"),
                          access_hint={"private":f.get("private"),"restricted_item":m.get("access-restricted-item")},
                          **({"original_file_bound": True} if isinstance(f.get("original"), str)
                             and f["original"] in original_names and f.get("source") == "derivative" else {}))
            for u in re.findall(r"https?://[^\s<>\"]+",flatten(m.get("description",""))):
                add_url(u.rstrip(".,);"),"IA item description")
    elif p=="zenodo":
        items=data["hits"]["hits"] if a=="search" else [data]
        if not isinstance(items,list):raise ValueError("invalid Zenodo records")
        for d in items:
            ident=str(d["id"]); m=d["metadata"]
            if not re.fullmatch(r"\d{1,16}",ident) or (a=="detail" and ident!=k):raise ValueError("Zenodo identity mismatch")
            declared_type = m.get("resource_type") or {}
            general = declared_type
            if isinstance(declared_type, dict):
                general = declared_type.get("type") or declared_type.get("id")
            kind = "dataset_record" if not general or general == "dataset" else "scholarly_record"
            x=resource(kind,ident,title=m.get("title",""),description=m.get("description",""),
                url="https://zenodo.org/records/"+ident,metadata_date=m.get("publication_date"),
                access_hint=m.get("access_right"),license_hint=m.get("license"),doi=m.get("doi"),
                resource_type=declared_type,subjects=m.get("keywords") or [],
                date_fields=m.get("dates"),temporalCoverage=m.get("temporal_coverage"),
                catalog_record_complete=a=="detail" or "files" in d,
                file_descriptors_present=bool(d.get("files")) if "files" in d else None)
            out.append(x)
            if a=="search" and "files" not in d:
                add_task(spec(p,"detail",ident),"Zenodo search record missing files",x["rank"])
            for f in d.get("files",[]):
                links=f.get("links") or {}
                file_item(ident,f.get("key"),links.get("content") or links.get("self"),size=f.get("size"),
                          declared_checksum=f.get("checksum"),access_hint=m.get("access_right"),source_resource_type=declared_type)
            for rel in m.get("related_identifiers",[]):
                why="Zenodo relation "+str(rel.get("relation","unknown"))
                if str(rel.get("scheme","")).lower()=="doi":doi_edge(rel.get("identifier"),why,record_id=ident,relation=rel.get("relation"))
                else:add_url(rel.get("identifier"),why,x["rank"],record_id=ident,relation=rel.get("relation"))
    elif p=="datacite":
        items=data["data"] if a=="search" else [data["data"]]
        if not isinstance(items,list):raise ValueError("invalid DataCite records")
        complete_records = set()
        for d in items:
            m=d["attributes"]; ident=normalize_doi(m.get("doi") or d.get("id"))
            if not ident:continue
            if a=="detail" and ident!=k:raise ValueError("DataCite identity mismatch")
            general = (m.get("types") or {}).get("resourceTypeGeneral")
            kind = {"Dataset": "dataset_record", "Collection": "collection_record"}.get(general, "scholarly_record")
            complete = {"url", "titles", "types", "descriptions", "subjects", "dates", "publicationYear",
                        "rightsList", "contentUrl", "relatedIdentifiers"} <= m.keys()
            x=resource(kind,
                ident,title=m.get("titles",""),title_fields=m.get("titles"),description=m.get("descriptions",""),url=m.get("url"),
                metadata_date=m.get("publicationYear"),date_fields=m.get("dates"),license_hint=m.get("rightsList"),
                resource_type=m.get("types"),subjects=[v.get("subject") for v in (m.get("subjects") or []) if isinstance(v,dict) and v.get("subject")],doi=ident,
                registration_agency="datacite",catalog_record_complete=a=="detail" or complete,
                file_descriptors_present=bool(m.get("contentUrl")))
            out.append(x)
            if a=="search":
                # The full registry entries in search responses expose the same
                # relations and file locators as detail. Keep sparse hits eligible.
                if complete:
                    complete_records.add(ident)
                else:
                    add_task(spec(p,"detail",ident),"DataCite search DOI",x["rank"])
            add_url(m.get("url"),"DataCite landing URL",x["rank"],record_id=ident,relation="dataset_landing")
            for u in m.get("contentUrl") or []:
                if safe_url(u):file_item(ident,unquote(urlsplit(u).path.rsplit("/",1)[-1]) or "content",u,license_hint=m.get("rightsList"))
            for rel in m.get("relatedIdentifiers") or []:
                why="DataCite relation "+str(rel.get("relationType","unknown"))
                if rel.get("relatedIdentifierType")=="DOI":doi_edge(rel.get("relatedIdentifier"),why,record_id=ident,relation=rel.get("relationType"))
                elif rel.get("relatedIdentifierType")=="URL":add_url(rel.get("relatedIdentifier"),why,x["rank"],record_id=ident,relation=rel.get("relationType"))
        if complete_records:
            children = [(child, why, rank) for child, why, rank in children
                        if child["provider"] != p or child["key"] not in complete_records]
    elif p=="crossref":
        m=data["message"]; items=m["items"] if a=="search" else [m]
        if not isinstance(items,list):raise ValueError("invalid Crossref records")
        for d in items:
            ident=normalize_doi(d.get("DOI"))
            if not ident:continue
            if a=="detail" and ident!=k:raise ValueError("Crossref identity mismatch")
            complete = "reference" in d or {"indexed", "type", "member"} <= d.keys()
            dataset = d.get("type") == "dataset"
            x=resource("dataset_record" if dataset else "scholarly_record",ident,title=d.get("title",""),description=d.get("abstract",""),
                       url=d.get("URL"),metadata_date=d.get("published"),license_hint=d.get("license"),doi=ident,
                       resource_type=d.get("type"),
                       registration_agency="crossref",catalog_record_complete=a=="detail" or complete)
            out.append(x)
            # A full /works hit already contains references and relations. A
            # sparse imported response still needs the provider's own detail.
            if a=="search" and not complete:
                add_task(spec(p,"detail",ident),"Crossref search DOI",x["rank"])
            for l in d.get("link",[]):
                url = safe_url(l.get("URL"))
                add_url(url,"Crossref full-text link",x["rank"],record_id=ident,
                        relation="distribution_download" if dataset else None)
                if dataset and url:
                    # Preserve explicitly linked dataset files with their own
                    # parent, including in multi-record search responses. A
                    # bibliography entry is not an acquisition attachment.
                    file_item(ident, unquote(urlsplit(url).path.rsplit("/", 1)[-1]) or "content", url,
                              source_resource_type="dataset", license_hint=d.get("license"),
                              metadata_content_type=l.get("content-type"), version=l.get("content-version"))
            for typ,rels in (d.get("relation") or {}).items():
                for rel in rels:
                    why="Crossref relation "+typ
                    if rel.get("id-type")=="doi":doi_edge(rel.get("id"),why,record_id=ident,relation=typ)
                    elif rel.get("id-type")=="uri":add_url(rel.get("id"),why,x["rank"],record_id=ident,relation=typ)
            if a=="detail" or complete:
                for r in d.get("reference",[]):
                    title=flatten([r.get("article-title"),r.get("volume-title"),r.get("unstructured")])
                    if r.get("DOI"):doi_edge(r["DOI"],"Crossref reference",title,record_id=ident)
                    elif title:
                        out.append(resource("unresolved_reference",title[:500],title=title))
    else:raise ValueError("unknown provider")
    full_page=a=="search" and len(items)>=ROWS
    if source_bulk_inventory.is_bulk(task):
        full_page = bool(source_bulk_inventory.response(task, data)[1])
    return out,children,full_page


class LinkParser(HTMLParser):
    def __init__(self, base):
        super().__init__(convert_charrefs=True)
        self.base=base;self.links=[];self.active=None;self.base_href=None
        self.text_prefix="";self.contexts={}
        self.headings = {}
        self.heading_level = None
        self.heading_text = ""
        self.item = None
        self.items = []
        self.structure = {}
        self.regions = []
    def handle_starttag(self,tag,attrs):
        d=dict(attrs)
        if tag in ("nav", "footer", "aside"):
            self.regions.append((tag, self.headings.copy()))
        if tag in ("h1", "h2", "h3", "h4", "h5", "h6"):
            self.heading_level = int(tag[1])
            self.headings = {n: h for n, h in self.headings.items() if n < self.heading_level}
            self.heading_text = ""
        if tag in ("li", "tr", "dd", "dt", "p"):
            self.items.append((tag, self.item))
            if tag != "p" or self.item is None:
                self.item = {"text": "", "first": None, "element": tag}
        if tag=="base" and self.base_href is None and d.get("href"):
            self.base_href=d["href"]
        if tag=="a" and d.get("href"):
            self.active=[d["href"],"",self.getpos()]
            self.links.append(self.active)
            self.contexts[self.getpos()]=self.text_prefix[-240:]
            position = self.getpos()
            if self.item is not None and self.item["first"] is None and not d["href"].startswith("#"):
                self.item["first"] = position
            self.structure[position] = ([self.headings[n] for n in sorted(self.headings)], self.item,
                                        self.regions[-1][0] if self.regions else "", str(d.get("rel") or ""))
        if tag=="meta" and str(d.get("name") or d.get("property") or "").lower() in ("citation_pdf_url","citation_doi","dc.identifier","dcterms.identifier"):
            self.links.append([d.get("content",""),"metadata identifier",self.getpos()])
        if tag=="link" and d.get("href"):
            rel=str(d.get("rel","")).lower()
            if any(x in rel for x in ("alternate","describedby","related","item")):
                self.links.append([d["href"],rel,self.getpos()])
    def handle_data(self,data):
        if self.heading_level is not None:
            self.heading_text = (self.heading_text + data)[:200]
        if self.item is not None and len(self.item["text"]) < 800:
            self.item["text"] = (self.item["text"] + data)[:800]
        if self.active:self.active[1]=(self.active[1]+data)[:400]
        self.text_prefix=(self.text_prefix+" "+data)[-480:]
    def handle_endtag(self,tag):
        if self.regions and self.regions[-1][0] == tag:
            _, self.headings = self.regions.pop()
        if self.heading_level is not None and tag == "h" + str(self.heading_level):
            self.headings[self.heading_level] = " ".join(self.heading_text.split())
            self.heading_level = None
        if self.items and tag == self.items[-1][0]:
            _, self.item = self.items.pop()
        if tag=="a":self.active=None


def document_links(raw, fmt, source_url):
    text=raw.decode("utf-8",errors="replace"); result=[]
    if fmt=="html":
        parser=LinkParser(source_url);parser.feed(text);parser.close()
        result=parser.links
        if parser.base_href:
            source_url=safe_url(urljoin(source_url,parser.base_href)) or source_url
    elif fmt=="tei":
        root=ET.fromstring(raw)
        for i,e in enumerate(root.iter()):
            tag=e.tag.rsplit("}",1)[-1]
            target=e.attrib.get("target") or e.attrib.get("ref")
            if tag in ("ref","ptr") and target:
                for u in target.split():result.append([u,"".join(e.itertext())[:400],["element",i]])
            if tag=="idno" and e.attrib.get("type","").lower()=="doi":
                result.append(["".join(e.itertext()),"TEI DOI",["element",i]])
    elif fmt=="text":
        for m in re.finditer(r"(?:https?|ftp)://[^\s<>\"']+|10\.\d{4,9}/[^\s<>\"']+",text):
            result.append([m.group().rstrip(".,);"),text[max(0,m.start()-160):m.start()][:160],["character",m.start()]])
    else:raise ValueError("unsupported document format")
    for raw_url,anchor,position in result:
        if not raw_url or raw_url.startswith(("#","mailto:","javascript:")):continue
        d=normalize_doi(raw_url)
        u="https://doi.org/"+d if d else safe_url(urljoin(source_url,raw_url))
        if u:
            link = {"url":u,"raw_url":raw_url,"context":anchor,"position":list(position),
                    "surrounding_context":parser.contexts.get(tuple(position),"") if fmt=="html" else ""}
            if fmt == "html":
                headings, item, region, rel = parser.structure.get(tuple(position), ([], None, "", ""))
                link.update(section_headings=headings, item_context=" ".join(item["text"].split()) if item else "",
                            primary_item_link=bool(item and item["first"] == tuple(position)), item_element=item["element"] if item else "",
                            html_region=region, link_rel=rel)
            yield link


BASE_DDL="""
CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY,value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS tasks(id TEXT PRIMARY KEY, provider TEXT NOT NULL, action TEXT NOT NULL,
 spec TEXT NOT NULL, family TEXT NOT NULL, depth INTEGER NOT NULL, priority INTEGER NOT NULL,
 state TEXT NOT NULL DEFAULT 'queued', created INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS edges(parent TEXT NOT NULL, child TEXT NOT NULL, relation TEXT NOT NULL,
 PRIMARY KEY(parent,child,relation)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS source_edges_child ON edges(child,parent);
CREATE INDEX IF NOT EXISTS source_task_queue ON tasks(state,provider,depth);
CREATE TABLE IF NOT EXISTS catalog_epoch_reservations(
 task_id TEXT PRIMARY KEY,epoch_id TEXT NOT NULL,action_id TEXT NOT NULL,reserved_at TEXT NOT NULL,
 blocked TEXT,
 UNIQUE(epoch_id,action_id)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS catalog_epoch_holds(
 task_id TEXT PRIMARY KEY,epoch_id TEXT NOT NULL,action_id TEXT NOT NULL,body TEXT NOT NULL,
 UNIQUE(epoch_id,action_id)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS bodies(sha TEXT PRIMARY KEY, bytes BLOB NOT NULL);
CREATE TABLE IF NOT EXISTS attempts(task_id TEXT PRIMARY KEY, started TEXT NOT NULL,
 ended TEXT, status TEXT NOT NULL, http_status INTEGER, url TEXT NOT NULL, sha TEXT, headers TEXT,
 error TEXT, family TEXT NOT NULL, provider TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS source_attempt_provider_started ON attempts(provider,started,task_id);
CREATE INDEX IF NOT EXISTS source_attempt_family ON attempts(family);
CREATE TABLE IF NOT EXISTS cooldown(provider TEXT PRIMARY KEY, until_epoch REAL NOT NULL);
CREATE TABLE IF NOT EXISTS documents(id TEXT PRIMARY KEY, sha TEXT NOT NULL, source_url TEXT NOT NULL, format TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS source_document_roles(
 document_id TEXT PRIMARY KEY,role TEXT NOT NULL CHECK(role IN ('finding_aid','original')),
 basis TEXT NOT NULL,scope TEXT NOT NULL DEFAULT '{}');
CREATE TABLE IF NOT EXISTS source_document_role_changes(
 seq INTEGER PRIMARY KEY AUTOINCREMENT,document_id TEXT UNIQUE NOT NULL);
CREATE TRIGGER IF NOT EXISTS source_document_role_insert AFTER INSERT ON source_document_roles BEGIN
 DELETE FROM source_document_role_changes WHERE document_id=new.document_id;
 INSERT INTO source_document_role_changes(document_id) VALUES(new.document_id);
END;
CREATE TRIGGER IF NOT EXISTS source_document_role_update AFTER UPDATE ON source_document_roles
 WHEN old.role IS NOT new.role OR old.basis IS NOT new.basis OR old.scope IS NOT new.scope BEGIN
 DELETE FROM source_document_role_changes WHERE document_id=new.document_id;
 INSERT INTO source_document_role_changes(document_id) VALUES(new.document_id);
END;
CREATE TRIGGER IF NOT EXISTS source_document_role_delete AFTER DELETE ON source_document_roles BEGIN
 DELETE FROM source_document_role_changes WHERE document_id=old.document_id;
 INSERT INTO source_document_role_changes(document_id) VALUES(old.document_id);
END;
CREATE TABLE IF NOT EXISTS source_document_parses(
 document_id TEXT PRIMARY KEY,parser TEXT NOT NULL,observations INTEGER NOT NULL,parsed_epoch REAL NOT NULL);
CREATE TABLE IF NOT EXISTS source_document_metadata(
 document_id TEXT PRIMARY KEY,revision TEXT NOT NULL,observations INTEGER NOT NULL,projected_epoch REAL NOT NULL);
CREATE TABLE IF NOT EXISTS proposals(parent TEXT NOT NULL, child TEXT NOT NULL, spec TEXT NOT NULL, family TEXT NOT NULL, depth INTEGER NOT NULL, priority INTEGER NOT NULL, relation TEXT NOT NULL, PRIMARY KEY(parent,child,relation));
CREATE TABLE IF NOT EXISTS doi_registry(
 doi TEXT PRIMARY KEY,provider TEXT NOT NULL,parent TEXT NOT NULL,complete INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS catalog_retries(
 task_id TEXT PRIMARY KEY,next_epoch REAL NOT NULL,scheduled_task TEXT);
CREATE INDEX IF NOT EXISTS catalog_retry_due ON catalog_retries(scheduled_task,next_epoch);
CREATE TABLE IF NOT EXISTS catalog_rate(
 provider TEXT NOT NULL,action TEXT NOT NULL,seconds REAL NOT NULL,source TEXT NOT NULL,
 PRIMARY KEY(provider,action));
""" + catalog_flow.DDL
DDL = BASE_DDL + source_payloads.LEGACY_DDL


def fetch_catalog_response(url, fetch, max_bytes=None):
    """Network-only phase; the coordinator owns every SQLite operation."""
    started_epoch, started_clock = time.time(), time.perf_counter()
    status="transport_error"; code=None; headers={}; body=b""; err=None
    try:
        code,headers,body=fetch(url)
        if max_bytes is not None and len(body)>max_bytes:status="truncated";body=body[:max_bytes]
        elif code==200:status="received"
        else:status="http_error"
    except ResponseReadError as exc:
        code, headers, body, err = exc.code, exc.headers, exc.partial, exc.reason
    except (OSError,URLError,TimeoutError,HTTPException) as exc:err=type(exc).__name__
    return {"status": status, "code": code, "headers": headers, "body": body, "error": err,
            "started_epoch": started_epoch, "active_seconds": time.perf_counter() - started_clock}


class _InvalidCatalogProjection(Exception):
    """Abort a response transaction whose projection partially wrote data."""


class Frontier:
    def __init__(self, path, policy=None):
        from .sqlite_runtime import connect, schema_lock
        self.db=connect(path)
        source_payloads.register(self.db)
        try:
            # Catalog, pages and optical start independently against this file.
            # Guard column inspection + ALTER and the multi-stage migrations,
            # never acquisition or parsing, against another initializer.
            with schema_lock(self.db):
                with self.db:
                    legacy = self.db.execute("SELECT 1 FROM sqlite_schema WHERE name='observations' AND type='table'").fetchone()
                    metadata = source_payloads.LEGACY_DDL if legacy else source_payloads.DDL
                    self.db.executescript("BEGIN IMMEDIATE;\n" + BASE_DDL + metadata + source_candidates.DDL)
                    if "complete" not in {r[1] for r in self.db.execute("PRAGMA table_info(doi_registry)")}:
                        self.db.execute("ALTER TABLE doi_registry ADD COLUMN complete INTEGER NOT NULL DEFAULT 0")
                    self.db.execute("INSERT OR IGNORE INTO settings VALUES('schema',?)",(SCHEMA,))
                    if self.db.execute("INSERT OR IGNORE INTO settings VALUES('source-document-role-feed-v1',lower(hex(randomblob(16))))").rowcount:
                        self.db.execute("INSERT OR IGNORE INTO source_document_role_changes(document_id) SELECT document_id FROM source_document_roles")
                if self.db.execute("SELECT value FROM settings WHERE key='schema'").fetchone()[0]!=SCHEMA:
                    raise ValueError("incompatible source frontier")
                from .discovery_policy import LivePolicy
                self.policy=LivePolicy(self.db,policy)
                source_candidates.initialize(self.db)
                with self.db:
                    catalog_relevance.initialize(self.db)
                self._upgrade_catalog()
                self._upgrade_access_waits()
                catalog_flow.initialize(self.db)
                source_scheduler_stats.initialize(self.db)
            self.compact_metadata = source_payloads.compact_enabled(self.db)
            from . import pipeline_metrics
            pipeline_metrics.initialize(self.db)
            from . import source_query_planner
            source_query_planner.initialize(self.db)
            from . import source_inventory
            source_inventory.initialize(self.db)
            from . import source_supply_planner
            source_supply_planner.initialize(self.db)
        except BaseException:
            self.db.close()
            raise
    def close(self):self.db.close()

    @contextmanager
    def export_snapshot(self):
        # Catalog acquisition and offline review can run in separate processes.
        # Keep tables, witnesses and report counts on the same committed view.
        self.db.execute("SAVEPOINT export_snapshot")
        try:
            yield
        finally:
            self.db.execute("RELEASE export_snapshot")

    def put_body(self,body):
        h=hashlib.sha256(body).hexdigest()
        self._insert_body(h, body)
        return h

    def _insert_body(self, sha, body):
        self.db.execute("INSERT OR IGNORE INTO bodies VALUES(?,?)", (sha, body))

    def routed(self, t):
        """Use exact observed DOI agency ownership, never a guessed prefix map."""
        if t["action"] == "detail" and t["provider"] in ("doi", "datacite", "crossref"):
            known = self.db.execute("SELECT provider FROM doi_registry WHERE doi=?", (t["key"],)).fetchone()
            if known:
                return {**t, "provider": known[0]}
            if t["provider"] in ("datacite", "crossref"):
                other = "datacite" if t["provider"] == "crossref" else "crossref"
                other_id = digest({**t, "provider": other})
                if self.db.execute("SELECT 1 FROM proposals WHERE child=? LIMIT 1", (other_id,)).fetchone():
                    return {**t, "provider": "doi"}
        return t

    def _upgrade_catalog(self):
        """Repair old dual-registry tasks and lost continuations from retained bytes.

        Receipts and response bodies are kept intact. This is an idempotent
        queue repair, not a reclassification of old HTTP failures as successes.
        """
        marker = "catalog-routes-and-continuations-v2"
        if self.db.execute("SELECT 1 FROM settings WHERE key=?", (marker,)).fetchone():
            return
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            if self.db.execute("SELECT 1 FROM settings WHERE key=?", (marker,)).fetchone():
                return
            for row in self.db.execute("""SELECT parent,body FROM observations
                    WHERE json_extract(body,'$.provider') IN ('crossref','datacite')
                    AND json_extract(body,'$.doi') IS NOT NULL ORDER BY parent,resource_id,locator""").fetchall():
                record = json.loads(row["body"])
                doi = normalize_doi(record.get("doi"))
                if doi:
                    self.db.execute("INSERT OR REPLACE INTO doi_registry(doi,provider,parent,complete) VALUES(?,?,?,?)",
                                    (doi, record["provider"], row["parent"],int(bool(record.get("catalog_record_complete")))))
            old = self.db.execute("""SELECT * FROM tasks WHERE action='detail'
                AND provider IN ('crossref','datacite')""").fetchall()
            for row in old:
                task = json.loads(row["spec"])
                routed = self.routed(task)
                if routed == task:
                    # Old generic DOI routing enqueued both registries. A
                    # configured one-provider detail is left as configured.
                    other = "datacite" if task["provider"] == "crossref" else "crossref"
                    duplicate = self.db.execute("SELECT 1 FROM tasks WHERE id=?", (digest({**task,"provider":other}),)).fetchone()
                    if not duplicate or self.db.execute("SELECT 1 FROM doi_registry WHERE doi=?", (task["key"],)).fetchone():
                        continue
                    routed = {**task,"provider":"doi"}
                if row["state"] == "queued":
                    self.db.execute("UPDATE tasks SET state='superseded_route' WHERE id=?", (row["id"],))
                    self.policy.state("catalog:" + row["id"], "superseded_route")
                if row["state"] in ("queued", "http_error"):
                    self.enqueue(routed,row["family"],row["depth"],row["priority"],row["id"],"repaired DOI agency route")
            for row in self.db.execute("""SELECT t.*,b.bytes FROM tasks t
                    JOIN attempts a ON a.task_id=t.id JOIN bodies b ON b.sha=a.sha
                    WHERE t.action='search' AND a.status='parsed'""").fetchall():
                try:
                    task = json.loads(row["spec"])
                    data = json.loads(row["bytes"])
                    _, _, full = parsed(task, data)
                    child = continuation(task, data, full)
                except (ValueError,KeyError,TypeError,AttributeError):
                    continue
                if child:
                    self.enqueue(child,row["family"],row["depth"],4,row["id"],"retained next search page")
            self.db.execute("""INSERT OR IGNORE INTO catalog_retries(task_id,next_epoch)
                SELECT a.task_id,max(?,coalesce(c.until_epoch,0)) FROM attempts a
                LEFT JOIN cooldown c ON c.provider=a.provider WHERE a.status='transport_error'
                OR (a.status='http_error' AND a.http_status IN (408,425,429,500,502,503,504))""",(time.time(),))
            self.db.execute("INSERT INTO settings VALUES(?,?)", (marker, utc()))

    def _upgrade_access_waits(self):
        marker="catalog-finite-access-waits-v1"
        if self.db.execute("SELECT 1 FROM settings WHERE key=?",(marker,)).fetchone():
            return
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            if self.db.execute("SELECT 1 FROM settings WHERE key=?",(marker,)).fetchone():
                return
            self.db.execute("UPDATE cooldown SET until_epoch=? WHERE until_epoch>=253402300799",(time.time()+3600,))
            self.db.execute("""INSERT OR IGNORE INTO catalog_retries(task_id,next_epoch)
                SELECT a.task_id,max(?,coalesce(c.until_epoch,0)) FROM attempts a
                LEFT JOIN cooldown c ON c.provider=a.provider WHERE a.http_status IN (401,403)
                AND a.status='http_error'""",(time.time()+3600,))
            self.db.execute("INSERT INTO settings VALUES(?,?)",(marker,utc()))

    def enqueue(self, t, family, depth, priority, parent, reason):
        original = spec(**t)
        t=self.routed(t)
        t=spec(**t); i=digest(t)
        if original != t:
            old_id = digest(original)
            self.db.execute("""INSERT OR IGNORE INTO tasks(id,provider,action,spec,family,depth,priority,state,created)
                VALUES(?,?,?,?,?,?,?,'superseded_route',?)""",
                (old_id,original["provider"],original["action"],canonical(original).decode(),family,depth,priority,time.time_ns()))
            self.db.execute("INSERT OR IGNORE INTO edges VALUES(?,?,?)", (old_id,i,"observed DOI agency route"))
            catalog_flow.register(self.db, old_id, original["action"], parent, reason)
        self.db.execute("""INSERT INTO tasks(id,provider,action,spec,family,depth,priority,created)
          VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET depth=min(depth,excluded.depth),
          priority=max(priority,excluded.priority)
          WHERE excluded.depth<tasks.depth OR excluded.priority>tasks.priority""",
          (i,t["provider"],t["action"],canonical(t).decode(),family,depth,priority,time.time_ns()))
        if t["action"] == "detail" and t["provider"] in ("crossref","datacite"):
            known = self.db.execute("SELECT parent FROM doi_registry WHERE doi=? AND provider=? AND complete=1",
                                    (t["key"],t["provider"])).fetchone()
            if known:
                self.db.execute("UPDATE tasks SET state='cached_metadata' WHERE id=? AND state='queued'",(i,))
                self.db.execute("INSERT OR IGNORE INTO edges VALUES(?,?,?)",(known[0],i,"complete registry metadata already retained"))
        self.db.execute("INSERT OR IGNORE INTO edges VALUES(?,?,?)",(parent,i,reason))
        catalog_flow.register(self.db, i, t["action"], parent, reason)
        from .discovery_policy import year_hint
        state=self.db.execute("SELECT state FROM tasks WHERE id=?",(i,)).fetchone()[0]
        self.policy.register("catalog:"+i,kind="catalog",family=family,url=endpoint(t),
            context=t["key"]+" "+reason,year=year_hint(t["key"]),operator="source-catalog-v1",
            parent=parent,state=state)
        closed = source_retirement.lookup(self.db, t)
        if closed:
            source_retirement.record(self.db, i, {"allowed": False, "reason": closed["reason"]})
        else:
            source_retirement.schedule(self.db, (i,))
        return i
    def init(self,cfg, *, active_seeds=None):
        if cfg.get("schema")!=SCHEMA:raise ValueError("bad seed schema")
        with self.db:
            catalog_relevance.register_seeds(self.db, cfg if active_seeds is None else active_seeds)
            for s in cfg["seeds"]:
                family=s["family"]
                if not isinstance(family,str) or not family:raise ValueError("missing family")
                t=spec(s["provider"],s.get("action","search"),s["key"])
                priority = s.get("priority", 30) if s.get("research_asset") else (5 if t["action"] == "search" else 20)
                self.enqueue(t, family, 0, priority, "seed:" + family, "configured public seed")
    def observe(self,parent,p,record,ordinal):
        return self.observe_many(parent, p, ((ordinal, record),))

    def observe_many(self, parent, p, records, *, batch_size=512):
        """Materialize a response in bounded batches without duplicating payloads."""
        if type(batch_size) is not int or batch_size < 1:
            raise ValueError("observation write batch must be positive")
        batch_size = min(batch_size, self.db.getlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER))
        if not self.db.in_transaction:
            self.db.execute("BEGIN IMMEDIATE")
        source = iter(records)
        context = {"containers": {}}
        totals = {"observation_records": 0, "new_observations": 0, "new_candidates": 0, "new_witnesses": 0}
        while batch := list(islice(source, batch_size)):
            prepared, agencies = [], []
            for ordinal, record in batch:
                rid = digest([p, record["kind"], record["identity"]])
                body = {**record, "provider": p, "resource_id": rid}
                prepared.append((rid, str(ordinal), canonical(body).decode(), record["rank"], record["kind"], body))
                agency = record.get("registration_agency")
                doi = normalize_doi(record.get("doi") or (record["identity"] if record["kind"] == "doi_registration" else None))
                if doi and agency in ("crossref", "datacite"):
                    agencies.append((doi, agency, parent, int(bool(record.get("catalog_record_complete")))))
            self.db.executemany("""INSERT INTO doi_registry(doi,provider,parent,complete) VALUES(?,?,?,?)
                ON CONFLICT(doi) DO UPDATE SET provider=excluded.provider,parent=excluded.parent,
                complete=CASE WHEN doi_registry.provider=excluded.provider THEN max(doi_registry.complete,excluded.complete)
                              ELSE excluded.complete END""", agencies)
            fresh = source_payloads.write_batch(self.db, parent, p, prepared, compact=self.compact_metadata)
            for _, _, _, _, kind, body in fresh:
                if kind in ("collection_record", "dataset_record", "scholarly_record"):
                    context["containers"].setdefault((p, body["identity"]), body)
            totals["observation_records"] += len(prepared)
            totals["new_observations"] += len(fresh)
            for rid, ordinal, encoded, _, kind, body in fresh:
                added, witness = source_candidates.record_observation(self.db, parent, rid, ordinal, body, context=context)
                totals["new_candidates"] += added
                totals["new_witnesses"] += witness
                if kind in ("file_descriptor", "file_locator_hint") and source_artifact(body):
                    from .discovery_policy import year_hint
                    if "origin" not in context:
                        context["origin"] = self.policy.resolve(parent)
                        node = self.db.execute("SELECT family FROM discovery_nodes WHERE id=?", (context["origin"],)).fetchone()
                        context["family"] = node[0] if node else p
                    self.policy.register("artifact:" + rid, kind="artifact", family=context["family"],
                        url=body.get("url", ""), context=(body.get("description") or "") + " " + str(body.get("name", "")) + " " + (body.get("surrounding_context") or ""),
                        year=year_hint(encoded), operator="source-file-review-v1", parent=context["origin"], state="unreviewed",
                        features={"temporal_state": source_candidates.semantics_for_witness(self.db, parent, body)["state"]})
            catalog_relevance.index_observations(self.db, parent, ((body, ordinal) for _, ordinal, _, _, _, body in fresh))
            from .source_inventory import catalog_changed, context_changed
            catalog_changed(self.db, p, (body for _, _, _, _, _, body in fresh))
            context_changed(self.db, (body.get("url") for _, _, _, _, _, body in fresh))
        catalog_relevance.mark_projected(self.db, parent)
        if totals["new_observations"]:
            catalog_relevance.source_changed(self.db, parent)
        return totals
    def record_document_role(self, document, role, basis, *, scope=None, preserve_original=False):
        """Bind an explicit use to these bytes, never derive it from a URL year."""
        if role not in ("finding_aid", "original") or not isinstance(basis, str) or not basis.strip():
            raise ValueError("document role requires finding_aid/original and an explicit basis")
        scope = {} if scope is None else scope
        if not isinstance(scope, dict) or set(scope) - {"source_semantics"}:
            raise ValueError("document scope only accepts bound source_semantics")
        if role == "finding_aid" and scope:
            raise ValueError("finding-aid metadata does not establish its own original scope")
        # Reusing an explicitly identified original as a discovery page does
        # not withdraw its independently supplied role and time claims.
        self.db.execute("""INSERT INTO source_document_roles VALUES(?,?,?,?)
            ON CONFLICT(document_id) DO UPDATE SET role=excluded.role,basis=excluded.basis,scope=excluded.scope
            WHERE ?=0 OR excluded.role='original' OR source_document_roles.role!='original'""",
            (document, role, basis, canonical(scope).decode(), int(preserve_original)))

    def import_document(self, path, fmt, source_url, family, *, role="finding_aid", source_scope=None):
        if not safe_url(source_url):raise ValueError("explicit public original document URL required")
        path=Path(path)
        if path.stat().st_size>MAX_BYTES:raise ValueError("document exceeds metadata cap; split locally")
        return self.import_document_bytes(path.read_bytes(),fmt,source_url,family,
                                          role=role,source_scope=source_scope)
    @staticmethod
    def _recorded_ia_search(raw, source_url):
        address = urlsplit(source_url)
        params = parse_qs(address.query)
        data = json.loads(raw)
        query = params.get("q", [])
        if not isinstance(data, dict):
            raise ValueError("retained IA search JSON must be an object")
        response = data.get("response", {})
        header = data.get("responseHeader", {})
        if not isinstance(response, dict) or not isinstance(header, dict) or not isinstance(header.get("params"), dict):
            raise ValueError("retained IA search lacks native response metadata")
        docs = response.get("docs")
        if (address.scheme != "https" or address.netloc != "archive.org"
                or address.path != "/advancedsearch.php" or address.fragment or len(query) != 1
                or params.get("output") != ["json"] or params.get("page", ["1"]) != ["1"]
                or header.get("status") != 0 or header["params"].get("query") != query[0]
                or response.get("start") != 0 or not isinstance(docs, list) or not 0 < len(docs) <= ROWS
                or any(not isinstance(record, dict) for record in docs)):
            raise ValueError("expected a retained first IA search page at its original JSON URL")
        rows, _, _ = parsed(spec("ia", "search", query[0]), data)
        if len(rows) != len(docs):
            raise ValueError("retained IA search page contains an invalid item identifier")
        return [(f"$.response.docs[{n}]", record) for n, record in enumerate(rows)]

    def import_document_bytes(self,raw,fmt,source_url,family,*,max_bytes=MAX_BYTES,
                              role="finding_aid",role_basis="explicit document import",source_scope=None):
        if not safe_url(source_url) or not family:raise ValueError("public source URL and family required")
        if max_bytes is not None and len(raw)>max_bytes:raise ValueError("document exceeds configured metadata limit; split locally")
        # Completion is separate from raw retention. An interrupted old import
        # can still be parsed; a fully materialized exact document is not
        # rescanned on every local reuse or repeated manifest submission.
        h=hashlib.sha256(raw).hexdigest(); doc=digest([h,source_url,fmt])
        if fmt == "ia-search" and role != "finding_aid":
            raise ValueError("a retained IA response can only be a finding aid")
        parsed_marker = self.db.execute("SELECT 1 FROM source_document_parses WHERE document_id=?", (doc,)).fetchone()
        ia_records = self._recorded_ia_search(raw, source_url) if fmt == "ia-search" and not parsed_marker else None
        self.record_document_role(doc,role,role_basis,scope=source_scope,preserve_original=True)
        if parsed_marker:
            # A retained parse marker does not replace its original. Restore an
            # explicitly resupplied missing body/document without reparsing it.
            if not self.db.execute("SELECT 1 FROM bodies WHERE sha=?", (h,)).fetchone():
                self.db.execute("INSERT INTO bodies VALUES(?,?)", (h, raw))
            self.db.execute("INSERT OR IGNORE INTO documents VALUES(?,?,?,?)", (doc, h, source_url, fmt))
            if fmt == "html":
                self.project_document_metadata(raw, doc, source_url)
            if fmt in ("wikipedia-revisions", "file-descriptors"):
                self.db.execute("INSERT OR IGNORE INTO edges VALUES(?,?,?)", ("family:" + family, doc,
                                "imported revisions" if fmt == "wikipedia-revisions" else "imported file manifest"))
            return doc
        retained = self.db.execute("SELECT 1 FROM documents WHERE id=?", (doc,)).fetchone() is not None
        started_epoch, started_clock = time.time(), time.perf_counter()
        self.put_body(raw)
        from .discovery_policy import year_hint
        self.policy.register("document:"+doc,kind="document",family=family,url=source_url,
            year=year_hint(source_url),operator="source-document-v1",parent="page:"+source_url,
            features={"local_available":True},state="parsed")
        if ia_records is not None:
            self.db.execute("INSERT OR IGNORE INTO documents VALUES(?,?,?,?)", (doc,h,source_url,fmt))
            observed = self.observe_many(doc, "ia", ia_records)
            self._document_parsed(doc, fmt, family, len(raw), observed, started_epoch, started_clock, retained)
            return doc
        if fmt == "wikipedia-revisions":
            if urlsplit(source_url).hostname != "en.wikipedia.org":
                raise ValueError("expected the original English Wikipedia revision source")
            from .wiki_references import parse as revision_references
            rows, _, _ = revision_references(json.loads(raw), 1)
            self.db.execute("INSERT OR IGNORE INTO documents VALUES(?,?,?,?)", (doc,h,source_url,fmt))
            observed = self.observe_many(doc, "wikipedia", enumerate(rows))
            self.db.execute("INSERT OR IGNORE INTO edges VALUES(?,?,?)", ("family:"+family,doc,"imported revisions"))
            self._document_parsed(doc, fmt, family, len(raw), observed, started_epoch, started_clock, retained)
            return doc
        if fmt == "file-descriptors":
            self.db.execute("SAVEPOINT import_manifest")
            try:
                self.db.execute("INSERT OR IGNORE INTO documents VALUES(?,?,?,?)", (doc, h, source_url, fmt))
                observed = self.observe_many(doc, "local_file_manifest", manifest_files(raw))
                self._document_parsed(doc, fmt, family, len(raw), observed, started_epoch, started_clock, retained)
            except BaseException:
                self.db.execute("ROLLBACK TO import_manifest")
                raise
            finally:
                self.db.execute("RELEASE import_manifest")
            self.db.execute("INSERT OR IGNORE INTO edges VALUES(?,?,?)", ("family:" + family, doc, "imported file manifest"))
            return doc
        self.db.execute("INSERT OR IGNORE INTO documents VALUES(?,?,?,?)",(doc,h,source_url,fmt))
        def linked_records():
            for i,l in enumerate(document_links(raw,fmt,source_url)):
                r=resource("file_locator_hint" if FILE_RE.search(l["url"]) else "locator_hint",
                    l["url"],url=l["url"],description=l["context"],anchor_text=l["context"],
                    **{k: v for k, v in l.items() if k not in ("context", "url")})
                yield i,r
                for t in route_url(l["url"]):
                    self.enqueue(t,family,0,20+r["rank"],doc,"document link at "+str(l["position"])+" "+l["context"]+" "+l["surrounding_context"])
        observed = self.observe_many(doc, "local_document", linked_records())
        for row in self.db.execute("SELECT DISTINCT e.child FROM edges e JOIN tasks t ON t.id=e.child WHERE e.parent=?", (doc,)):
            self.review_catalog_task(row[0])
        if fmt == "html":
            projected = self.project_document_metadata(raw, doc, source_url)
            for key in observed:
                observed[key] += projected[key]
        self._document_parsed(doc, fmt, family, len(raw), observed, started_epoch, started_clock, retained)
        return doc

    def project_document_metadata(self, raw, doc, source_url):
        """Project source metadata and pagination without replaying anchor rows."""
        from .source_page_discovery import (structured_records, navigation_records, described_item_records,
            STRUCTURED_VERSION, NAVIGATION_VERSION, DOCUMENT_METADATA_VERSION)
        from .source_inventory import project_document
        native = project_document(self, raw, doc, source_url)
        from .parser_factory.store import project_document as project_parser_rules
        from .parser_factory.tasks import note_document as note_parser_task_document
        rule_projection = project_parser_rules(self, raw, doc, source_url)
        for key in native:
            native[key] += rule_projection[key]
        revision = DOCUMENT_METADATA_VERSION
        row = self.db.execute("SELECT revision FROM source_document_metadata WHERE document_id=?", (doc,)).fetchone()
        if row and row[0] == revision:
            note_parser_task_document(self, doc, source_url)
            return native
        # Keep original anchor ordinals immutable. Structured entries have their
        # own locator namespace, so upgrading never rewrites historical rows.
        node = self.db.execute("SELECT family FROM discovery_nodes WHERE id=?", (self.policy.resolve(doc),)).fetchone()
        family = node[0] if node else "source-discovery"
        navigation = False
        def records():
            nonlocal navigation
            for n, record in enumerate(structured_records(raw, source_url)):
                yield "metadata:" + STRUCTURED_VERSION + ":" + str(n), record
                for task in route_url(record.get("url")):
                    self.enqueue(task, family, 0, 20 + record["rank"], doc,
                                 "structured source relationship at " + record["metadata_locator"])
            for n, record in enumerate(navigation_records(raw, source_url)):
                navigation = True
                yield "navigation:" + NAVIGATION_VERSION + ":" + str(n), record
            anchors = (json.loads(row[0]) for row in self.db.execute("""SELECT body FROM observations
                WHERE parent=? AND locator NOT GLOB '*[^0-9]*'""", (doc,)))
            for n, record in enumerate(described_item_records(raw, source_url, links=anchors)):
                navigation = True
                yield "inventory:primary-item-contents-v1:" + str(n), record
                for task in route_url(record["url"]):
                    self.enqueue(task, family, 0, 20 + record["rank"], doc,
                                 "source item contents at " + record["inventory_locator"])
        observed = self.observe_many(doc, "local_document", records())
        for key in observed:
            observed[key] += native[key]
        if navigation and observed["new_observations"] and self.db.execute(
                "SELECT 1 FROM sqlite_master WHERE name='page_expansion_changes' AND type='table'").fetchone():
            # Projection batches can finish after the one-off Pages replay.
            # Wake only this retained document, including legacy metadata DBs.
            self.db.execute("""INSERT OR IGNORE INTO page_expansion_changes SELECT ?
                WHERE EXISTS(SELECT 1 FROM page_tasks WHERE document_id=?)""", (doc, doc))
        for row in self.db.execute("SELECT DISTINCT e.child FROM edges e JOIN tasks t ON t.id=e.child WHERE e.parent=?", (doc,)):
            self.review_catalog_task(row[0])
        self.db.execute("""INSERT INTO source_document_metadata VALUES(?,?,?,?)
            ON CONFLICT(document_id) DO UPDATE SET revision=excluded.revision,
            observations=excluded.observations,projected_epoch=excluded.projected_epoch""",
            (doc, revision, observed["observation_records"], time.time()))
        # Only already-declared authoring scopes collect bounded references.
        # Ordinary metadata has been projected before an Agent sees its gaps.
        note_parser_task_document(self, doc, source_url)
        return observed

    def refresh_document_metadata(self, *, limit=128):
        """Incrementally reuse retained HTML after extractor upgrades; no HTTP."""
        if type(limit) is not int or limit < 1:
            raise ValueError("metadata projection batch size must be positive")
        from .source_page_discovery import DOCUMENT_METADATA_VERSION
        key = "source-jsonld-document-cursor:" + DOCUMENT_METADATA_VERSION
        saved = self.db.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
        after = int(saved[0]) if saved else 0
        rows = self.db.execute("""SELECT rowid AS seq,id,sha,source_url FROM documents
            WHERE rowid>? AND format='html' ORDER BY rowid LIMIT ?""", (after, limit + 1)).fetchall()
        projected = observations = 0
        with self.db:
            for row in rows[:limit]:
                after = row["seq"]
                if self.db.execute("SELECT 1 FROM source_document_metadata WHERE document_id=? AND revision=?",
                                   (row["id"], DOCUMENT_METADATA_VERSION)).fetchone():
                    continue
                body = self.db.execute("SELECT bytes FROM bodies WHERE sha=?", (row["sha"],)).fetchone()
                if body is None:
                    # A missing retained original stays recoverable by explicit
                    # reimport; never synthesize structured metadata for it.
                    continue
                observed = self.project_document_metadata(body[0], row["id"], row["source_url"])
                observations += observed["new_observations"]
                projected += 1
            if rows:
                self.db.execute("INSERT OR REPLACE INTO settings VALUES(?,?)", (key, str(after)))
        from .source_inventory import project_document_changes
        changed = project_document_changes(self, limit)
        from .parser_factory.store import project_changes as project_parser_changes
        parser_changes = project_parser_changes(self, limit)
        return {"considered": min(limit, len(rows)) + changed["considered"] + parser_changes["considered"],
                "projected": projected + changed["projected"] + parser_changes["projected"],
                "new_observations": observations + changed["new_observations"] + parser_changes["new_observations"],
                "parser_factory": parser_changes,
                "more": len(rows) > limit or changed["more"] or parser_changes["more"]}

    def _document_parsed(self, doc, fmt, family, size, observed, started_epoch, started_clock, retained):
        from . import pipeline_metrics
        finished = time.time()
        self.db.execute("INSERT INTO source_document_parses VALUES(?,?,?,?)",
                        (doc, "source-document-v1:" + fmt, observed["observation_records"], finished))
        pipeline_metrics.record_batch(self.db, "document:" + doc, stage="parse", family=pipeline_metrics.dimension(family),
            counters={"parsed_sources": 1, "observation_records": observed["observation_records"], "input_bytes": size},
            started_at=started_epoch, finished_at=max(started_epoch, finished),
            active_seconds=time.perf_counter() - started_clock, historical=retained,
            context={"source_id": doc, "format": fmt})
    def propose(self,parent,t,family,depth,priority,reason):
        t=self.routed(t)
        cid=digest(t)
        self.db.execute("INSERT OR IGNORE INTO proposals VALUES(?,?,?,?,?,?,?)",
           (parent,cid,canonical(t).decode(),family,depth,priority,reason))
        return cid
    def admit(self,cid):
        rows=self.db.execute("SELECT * FROM proposals WHERE child=? ORDER BY priority DESC,depth,parent",(cid,)).fetchall()
        if not rows:raise ValueError("unknown proposal ID")
        with self.db:
            for r in rows:
                task_id = self.enqueue(json.loads(r["spec"]),r["family"],r["depth"],r["priority"],r["parent"],r["relation"])
                self.review_catalog_task(task_id)
    def review_catalog_task(self, task_id):
        """Apply a scheduling decision inside the caller's transaction."""
        row = self.db.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()
        decision = catalog_relevance.evaluate_pending(self.db, row)
        source_retirement.record(self.db, row, decision)
        return decision
    def choose(self, providers, max_depth, excluded=(), families=None, root_search_only=False,
               search_providers=None, detail_providers=None, max_pages=None, *, epoch_task_id=None, exclude_tasks=()):
        ps=[p for p in providers if p not in excluded]
        if not ps or (families is not None and not families):return None
        family_clause = ""
        if families is not None:
            family_clause = " AND t.family IN (" + ",".join("?" for _ in families) + ")"
        root_clause = " AND t.action='search' AND t.depth=0" if root_search_only else ""
        search_providers = providers if search_providers is None else search_providers
        detail_providers = providers if detail_providers is None else detail_providers
        search_clause = " AND (t.action!='search' OR t.provider IN (" + ",".join("?" for _ in search_providers) + "))"
        detail_clause = " AND (t.action!='detail' OR t.provider IN (" + ",".join("?" for _ in detail_providers) + "))"
        placeholders=",".join("?" for _ in ps)
        exclude_clause = " AND t.id NOT IN (" + ",".join("?" for _ in exclude_tasks) + ")" if exclude_tasks else ""
        reserved = """EXISTS(SELECT 1 FROM catalog_epoch_reservations epoch WHERE epoch.task_id=t.id)"""
        epoch_clause = (f" AND t.id=? AND {reserved}" if epoch_task_id else
                        f" AND (NOT EXISTS(SELECT 1 FROM catalog_epoch_reservations) OR NOT {reserved})"
                        " AND (NOT EXISTS(SELECT 1 FROM catalog_epoch_holds) OR NOT EXISTS("
                        "SELECT 1 FROM catalog_epoch_holds hold WHERE hold.task_id=t.id))")
        # Known source/search routes precede generic citation expansion. Every
        # fifth admission uses the oldest eligible task, so no intent is banned
        # or starved by an indefinitely growing supply lane. An installed live
        # policy retains its own ranking/exploration contract.
        explore = not self.policy.enabled and source_scheduler_stats.total(self.db) % 5 == 4
        order = ("t.created ASC,t.id ASC" if explore else
                 "coalesce(intent.rank,1) DESC,spent ASC,t.priority DESC,t.depth ASC,t.created ASC,t.id ASC")
        if self.policy.enabled:
            order = "spent ASC,t.priority DESC,t.depth ASC,t.created ASC,t.id ASC"
        rows=self.db.execute(f"""SELECT t.*,coalesce(a.requests,0) AS spent,
          coalesce(intent.intent,'unknown') AS catalog_intent FROM tasks t
          LEFT JOIN catalog_task_intents intent ON intent.task_id=t.id
          LEFT JOIN catalog_schedule_families a ON a.family=t.family
          LEFT JOIN cooldown c ON c.provider=t.provider
          LEFT JOIN catalog_rate rate ON rate.provider=t.provider AND rate.action=t.action
          LEFT JOIN catalog_rate shared_rate ON shared_rate.provider=t.provider AND shared_rate.action='*'
          LEFT JOIN catalog_schedule_providers shared_clock
                     ON shared_clock.provider=t.provider
          LEFT JOIN catalog_schedule_actions clock
                     ON clock.provider=t.provider AND clock.action=t.action
          WHERE t.state='queued' AND (? IS NULL OR t.depth<=?) AND t.provider IN ({placeholders})
          AND coalesce(c.until_epoch,0)<=? {family_clause} {root_clause} {search_clause} {detail_clause} {epoch_clause} {exclude_clause}
          AND (t.action!='search' OR ? IS NULL OR json_extract(t.spec,'$.page')<=?)
          AND (rate.seconds IS NULL OR coalesce((julianday(clock.last_started)-2440587.5)*86400,0)+rate.seconds<=?)
          AND (shared_rate.seconds IS NULL OR coalesce((julianday(shared_clock.last_started)-2440587.5)*86400,0)+shared_rate.seconds<=?)
          ORDER BY {order} LIMIT ?""",
          (max_depth,max_depth,*ps,time.time(),*(families or ()),*search_providers,*detail_providers,
           *((epoch_task_id,) if epoch_task_id else ()),*exclude_tasks,max_pages,max_pages,time.time(),time.time(),
           128))
        # Limit work per admission, not the discovery scope. A durable upgrade
        # cursor drains older queued operations; no rejected task reaches HTTP.
        eligible = []
        for row in rows.fetchall():
            decision = catalog_relevance.evaluate_pending(self.db, row)
            if decision["allowed"]:
                eligible.append(row)
            else:
                source_retirement.record(self.db, row, decision)
        if not self.policy.enabled:
            from . import discovery_feedback
            if explore:
                return eligible[0] if eligible else None
            return discovery_feedback.select_unconfigured(self.policy, "catalog", eligible)
        return self.policy.select("catalog",eligible)

    def configure_http_limits(self,fetch):
        # The real HTTP transport supplies published guest limits. Offline
        # replays do not impose network delays. Observed response headers can
        # replace these defaults for the same provider/request type.
        with self.db:
            for (provider,action),(seconds,source) in getattr(fetch,"catalog_limits",{}).items():
                self.db.execute("INSERT OR IGNORE INTO catalog_rate VALUES(?,?,?,?)",(provider,action,seconds,source))

    def record_rate_headers(self,task,headers):
        provider,action=task["provider"],task["action"]
        seconds=None
        try:
            if provider=="crossref" and "x-rate-limit-limit" in headers and "x-rate-limit-interval" in headers:
                span=re.fullmatch(r"([0-9]+(?:\.[0-9]+)?)s",headers["x-rate-limit-interval"])
                if span:
                    seconds=float(span[1])/float(headers["x-rate-limit-limit"])
            elif provider=="zenodo" and "x-ratelimit-limit" in headers:
                seconds=max(3600/2000,60/float(headers["x-ratelimit-limit"]))
            if seconds is not None and 0<seconds<=86400:
                self.db.execute("INSERT OR REPLACE INTO catalog_rate VALUES(?,?,?,?)",(provider,action,seconds,"response_headers"))
            if headers.get("x-ratelimit-remaining")=="0" and "x-ratelimit-reset" in headers:
                until=float(headers["x-ratelimit-reset"])
                if until>time.time():
                    self.db.execute("INSERT INTO cooldown VALUES(?,?) ON CONFLICT(provider) DO UPDATE SET until_epoch=max(until_epoch,excluded.until_epoch)",(provider,until))
        except (TypeError,ValueError,ZeroDivisionError):
            pass
    def recover_retries(self, now=None):
        now = time.time() if now is None else now
        scheduled = 0
        with self.db:
            for row in self.db.execute("""SELECT t.* FROM catalog_retries r JOIN tasks t ON t.id=r.task_id
                    WHERE r.scheduled_task IS NULL AND r.next_epoch<=?""", (now,)).fetchall():
                task = json.loads(row["spec"])
                task["retry"] = task.get("retry", 0) + 1
                child = self.enqueue(task,row["family"],row["depth"],row["priority"],row["id"],"retry after provider cooldown")
                self.review_catalog_task(child)
                self.db.execute("UPDATE catalog_retries SET scheduled_task=? WHERE task_id=?", (child,row["id"]))
                scheduled += 1
        return scheduled

    def recover_interrupted(self):
        """Call while owning the catalog lock; no collector GET can still be in flight."""
        with self.db:
            self.db.execute("""UPDATE attempts SET ended=?,status='interrupted',error=coalesce(error,'collector_interrupted')
                WHERE task_id IN (SELECT id FROM tasks WHERE state='started') AND ended IS NULL""",(utc(),))
            self.db.execute("""INSERT OR IGNORE INTO catalog_retries(task_id,next_epoch)
                SELECT t.id,max(?,coalesce(c.until_epoch,0)) FROM tasks t LEFT JOIN cooldown c ON c.provider=t.provider
                WHERE t.state='started'""",(time.time(),))
            self.db.execute("UPDATE tasks SET state='interrupted' WHERE state='started'")

    def recover_redirects(self):
        """Repair retained Zenodo redirects without rewriting their old receipts."""
        marker = "catalog-zenodo-observed-redirects-v1"
        if self.db.execute("SELECT 1 FROM settings WHERE key=?", (marker,)).fetchone():
            return 0
        scheduled = 0
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            if self.db.execute("SELECT 1 FROM settings WHERE key=?", (marker,)).fetchone():
                return 0
            rows = self.db.execute("""SELECT t.*,a.http_status,a.headers FROM tasks t
                JOIN attempts a ON a.task_id=t.id WHERE t.provider='zenodo' AND t.action='detail'
                AND a.http_status IN (301,302,303,307,308)""").fetchall()
            for row in rows:
                try:
                    child = catalog_redirect(json.loads(row["spec"]), row["http_status"], json.loads(row["headers"] or "{}"))
                except (ValueError, TypeError, AttributeError):
                    continue
                if child is not None:
                    exists = self.db.execute("SELECT 1 FROM tasks WHERE id=?", (digest(child),)).fetchone()
                    self.enqueue(child, row["family"], row["depth"], row["priority"], row["id"],
                                 "retained Zenodo Location redirect")
                    scheduled += int(exists is None)
            self.db.execute("INSERT INTO settings VALUES(?,?)", (marker, utc()))
        return scheduled

    def schedule_inventory_fallback(self, row, task):
        if source_bulk_inventory.fallback_authorized(self.db, row["id"], task):
            child = spec("ia", "search", task["key"], revisit=task.get("revisit"), bulk_offset=True)
            self.enqueue(child, row["family"], row["depth"], row["priority"], row["id"],
                         "retained IA bad cursor, restart bounded inventory")

    def recover_inventory_fallbacks(self):
        marker = "catalog-ia-bad-cursor-offset-v1"
        if self.db.execute("SELECT 1 FROM settings WHERE key=?", (marker,)).fetchone():
            return
        with self.db:
            rows = self.db.execute("""SELECT t.* FROM tasks t JOIN attempts a ON a.task_id=t.id
                WHERE t.provider='ia' AND t.action='search' AND a.status='http_error' AND a.http_status=400
                  AND json_extract(t.spec,'$.cursor') IS NOT NULL""").fetchall()
            for row in rows:
                self.schedule_inventory_fallback(row, json.loads(row["spec"]))
            self.db.execute("INSERT OR IGNORE INTO settings VALUES(?,?)", (marker, utc()))

    @staticmethod
    def _prepare_catalog_projection(t, data):
        resources, children, full = parsed(t, data)
        children = sorted(children, key=lambda c: (-c[2], digest(c[0]), c[1]))
        return resources, children, continuation(t, data, full)

    def materialize(self, row, data, *, max_children=None):
        """Project one decoded response inside the caller's transaction.

        Live acquisition and explicit offline recovery use the same routing,
        provenance and continuation rules. Neither this helper nor its parser
        performs HTTP, commits, changes a request receipt or awards evidence.
        """
        t = json.loads(row["spec"])
        return self._materialize(row, t, data, self._prepare_catalog_projection(t, data), max_children)

    def _materialize(self, row, t, data, projection, max_children):
        resources, children, next_page = projection
        tid, provider = row["id"], t["provider"]
        if provider == "ia":
            source_bulk_inventory.verify_offset_progress(self.db, t, data, resources)
            from .source_supply_planner import bind_holding_results
            bind_holding_results(self.db, t, resources)
            if t["action"] == "detail":
                for record in resources:
                    if record.get("kind") == "collection_record" and record.get("identity") == t["key"]:
                        scope = source_bulk_inventory.detail_scope(self.db, tid, record)
                        if scope:
                            record["bulk_inventory_key"] = scope
        observed = self.observe_many(tid, provider, enumerate(resources))
        # Retain every observation/proposal even under an explicit fan-out cap.
        proposals, admitted = set(), {}
        created = 0
        for child, why, rank in children:
            child = self.routed(child)
            cid = digest(child)
            if cid == tid or (cid, why) in proposals:
                continue
            proposals.add((cid, why))
            self.propose(tid, child, row["family"], row["depth"] + 1, 20 + rank, why)
            if cid not in admitted:
                existing = self.db.execute("SELECT 1 FROM tasks WHERE id=?", (cid,)).fetchone() is not None
                admitted[cid] = existing or max_children is None or created < max_children
                created += int(admitted[cid] and not existing)
            if admitted[cid]:
                self.enqueue(child, row["family"], row["depth"] + 1, 20 + rank, tid, why)
        for cid, accepted in admitted.items():
            if accepted:
                self.review_catalog_task(cid)
        if next_page:
            cid = self.enqueue(next_page, row["family"], row["depth"], 4, tid, "next search page")
            self.review_catalog_task(cid)
        return {**observed, "reference_seeds_seen": sum(r["kind"] == "historical_reference_seed" for r in resources)}

    def complete_catalog_response(self, row, result, *, max_children=None):
        """Commit one finished response on the caller/coordinator thread."""
        t = json.loads(row["spec"])
        status, headers, body, err = (result[k] for k in ("status", "headers", "body", "error"))
        completed_clock = time.perf_counter()
        received = status == "received"
        data = projection = None
        if received:
            try:
                data = json.loads(body)
                projection = self._prepare_catalog_projection(t, data)
            except (ValueError, KeyError, TypeError, AttributeError, UnicodeError) as exc:
                status = "invalid_response"
                err = type(exc).__name__
        encoded_headers = canonical(headers).decode()
        h = hashlib.sha256(body).hexdigest() if body else None
        try:
            return self._commit_catalog_response(row, t, result, status, err, received, h, encoded_headers,
                                                 data, projection, max_children, completed_clock)
        except _InvalidCatalogProjection as exc:
            # The response owned this transaction. All tentative writes are gone.
            # Store the original and record the invalid response without projecting it again.
            return self._commit_catalog_response(row, t, result, "invalid_response", type(exc.__cause__).__name__,
                                                 received, h, encoded_headers, None, None, max_children, completed_clock)

    def _commit_catalog_response(self, row, t, result, status, err, received, h, encoded_headers,
                                 data, projection, max_children, completed_clock):
        tid, p = row["id"], t["provider"]
        code, headers, body = (result[k] for k in ("code", "headers", "body"))
        started_epoch = result["started_epoch"]
        observed = {"new_candidates": 0, "observation_records": 0}
        # An existing caller transaction needs a savepoint to retain its earlier writes
        # on a recoverable projection error. The normal catalog path owns the transaction.
        savepoint = self.db.in_transaction and status == "received"
        with self.db:
            from . import source_http_clock
            source_http_clock.observe_latency(self.db, endpoint(t), headers, success=received)
            self.record_rate_headers(t,headers)
            if h is not None:
                self._insert_body(h, body)
            # The complete response bytes already exist inside this transaction.
            # Bind them before child admission; a failed projection still rolls
            # back its observations and keeps this actual acquisition receipt.
            self.db.execute("UPDATE attempts SET sha=?,headers=? WHERE task_id=?",
                            (h,encoded_headers,tid))
            child = catalog_redirect(t, code, headers)
            if child is not None and status == "http_error":
                self.enqueue(child, row["family"], row["depth"], row["priority"], tid,
                             "observed Zenodo Location redirect")
                status = "redirected"
            if status=="received":
                if savepoint:
                    self.db.execute("SAVEPOINT parse_result")
                try:
                    observed = self._materialize(row, t, data, projection, max_children)
                except (ValueError,KeyError,TypeError,AttributeError,UnicodeError) as exc:
                    if not savepoint:
                        raise _InvalidCatalogProjection from exc
                    self.db.execute("ROLLBACK TO parse_result")
                    self.db.execute("RELEASE parse_result")
                    status="invalid_response";err=type(exc).__name__
                else:
                    if savepoint:
                        self.db.execute("RELEASE parse_result")
                    status="parsed"
            if code in (401,403,429,503):
                delay=min(86400,3600*2**min(t.get("retry",0),5)) if code in (401,403) else 300
                v=headers.get("retry-after")
                if v:
                    try:delay=max(0,float(v))
                    except (ValueError,TypeError):
                        try:delay=max(0,parsedate_to_datetime(v).timestamp()-time.time())
                        except (ValueError,TypeError,OverflowError):pass
                until=time.time()+delay
                self.db.execute("INSERT INTO cooldown VALUES(?,?) ON CONFLICT(provider) DO UPDATE SET until_epoch=max(until_epoch,excluded.until_epoch)",(p,until))
            if code in (401,403,408,425,429,500,502,503,504) or status == "transport_error":
                delay = min(3600, 30 * 2 ** min(t.get("retry", 0), 7))
                cooldown = self.db.execute("SELECT until_epoch FROM cooldown WHERE provider=?", (p,)).fetchone()
                next_epoch=max(time.time(),cooldown[0]) if code in (401,403,429,503) and cooldown else time.time()+delay
                self.db.execute("INSERT OR IGNORE INTO catalog_retries(task_id,next_epoch) VALUES(?,?)",
                                (tid,next_epoch))
            self.db.execute("UPDATE attempts SET ended=?,status=?,http_status=?,sha=?,headers=?,error=? WHERE task_id=?",
                (utc(),status,code,h,encoded_headers,err,tid))
            self.db.execute("UPDATE tasks SET state=? WHERE id=?",(status,tid))
            if code == 400 and status == "http_error" and source_bulk_inventory.is_bulk(t):
                self.schedule_inventory_fallback(row, t)
            self.policy.state("catalog:"+tid,status)
            source_retirement.schedule(self.db, (r[0] for r in self.db.execute(
                "SELECT child FROM edges WHERE parent=?", (tid,))))
            from . import pipeline_metrics
            finished_epoch = max(started_epoch, time.time())
            active_seconds = result["active_seconds"] + time.perf_counter() - completed_clock
            from .discovery_feedback import record_cost
            record_cost(self.policy, "catalog:" + tid, "catalog:" + tid, stage="discover",
                requests=1, received_bytes=len(body), active_seconds=active_seconds,
                elapsed_seconds=max(0, finished_epoch - started_epoch),
                provenance={"task_id": tid, "http_status": code, "response_sha256": h})
            fresh = pipeline_metrics.record_batch(self.db, "catalog:" + tid, stage="discover", family=pipeline_metrics.dimension(row["family"]),
                counters={"requests": 1, "http_successes": int(code == 200), "received_bytes": len(body),
                          "parsed_responses": int(status == "parsed"), "invalid_responses": int(status == "invalid_response"),
                          "truncated_responses": int(status == "truncated"), "transport_errors": int(status == "transport_error"),
                          "sources_discovered": observed["new_candidates"] if status == "parsed" else 0,
                          "observation_records": observed["observation_records"] if status == "parsed" else 0},
                started_at=started_epoch, finished_at=finished_epoch,
                active_seconds=active_seconds, context={"task_id": tid})
            if fresh:
                catalog_flow.record_result(self.db, row, parsed=status == "parsed",
                    candidates=observed["new_candidates"] if status == "parsed" else 0,
                    observations=observed["observation_records"] if status == "parsed" else 0,
                    received_bytes=len(body), active_seconds=active_seconds,
                    started_epoch=started_epoch, finished_epoch=finished_epoch)
            if status == "parsed" and t["action"] == "search":
                from .source_supply_planner import record_enumeration
                record_enumeration(self.db, t, tid)
        return {"parsed": int(status == "parsed"), "status": status,
                "blocked_provider": p if code in (401, 403, 429, 503) else None,
                "reference_seeds_seen": observed.get("reference_seeds_seen", 0)}

    def start_catalog_request(self, providers, *, interval=0, excluded=(), families=None,
                              prefer_root_search=False, search_providers=None, detail_providers=None,
                              max_depth=None, max_pages=None, waiting=None, epoch_task_id=None, dispatch_admission=None):
        """Reserve one ready request before handing its HTTP work to a thread.

        The catalog owner calls this and completion on one SQLite connection.
        Started receipts count against the daily allowance while HTTP is in flight.
        """
        from . import source_http_clock
        paced = set(excluded)
        deferred = []
        while len(deferred) < 8:
            with self.db:
                self.db.execute("BEGIN IMMEDIATE")
                row = self.choose(providers, max_depth, paced, families,
                    root_search_only=prefer_root_search, search_providers=search_providers,
                    detail_providers=detail_providers, max_pages=max_pages, epoch_task_id=epoch_task_id,
                    exclude_tasks=deferred)
                if row is None and prefer_root_search:
                    row = self.choose(providers, max_depth, paced, families,
                        search_providers=search_providers, detail_providers=detail_providers, max_pages=max_pages,
                        epoch_task_id=epoch_task_id, exclude_tasks=deferred)
                if row is None:
                    return None
                row = dict(row)
                task = json.loads(row["spec"])
                provider, url, now = task["provider"], endpoint(task), time.time()
                last = source_scheduler_stats.last_started(self.db, provider)
                if last and datetime.fromisoformat(last).timestamp() + interval > now:
                    if waiting is not None:
                        waiting.append({"provider": provider, "action": "*", "reason": "configured_interval",
                                        "next_epoch": datetime.fromisoformat(last).timestamp() + interval})
                    paced.add(provider)
                    continue
                if dispatch_admission is not None and not dispatch_admission(self.db, row):
                    deferred.append(row["id"])
                    if waiting is not None:
                        waiting.append({"provider": provider, "action": row["action"], "reason": "shared_dispatch_wait",
                                        "next_epoch": now + 1})
                    continue
                if source_http_clock.enabled(self.db):
                    delay = source_http_clock.reserve(self.db, url, interval, now=now)
                    if delay:
                        paced.add(provider)
                        if waiting is not None:
                            waiting.append({"provider": provider, "action": "*", "reason": "shared_host_clock",
                                            "next_epoch": now + delay})
                        # The host clock already persists this scheduling fact.
                        # Copying it into the HTTP-failure cooldown would turn a
                        # later relaxed rate into an obsolete hard deadline.
                        continue
                changed = self.db.execute("UPDATE tasks SET state='started' WHERE id=? AND state='queued'", (row["id"],)).rowcount
                if not changed:
                    continue
                self.policy.state("catalog:" + row["id"], "started")
                self.db.execute("INSERT INTO attempts(task_id,started,status,url,family,provider) VALUES(?,?,?,?,?,?)",
                    (row["id"], utc(), "started", url, row["family"], provider))
            return row, url

    def run(self, *, providers, limit, interval, max_depth=None, max_pages=None, max_children=None,
            fetch, sleeper=time.sleep, summarize=True, families=None, prefer_root_search=False,
            search_providers=None, detail_providers=None, max_bytes=None, dispatch_admission=None):
        if not providers or any(p not in PROVIDERS for p in providers):raise ValueError("invalid providers")
        if (type(limit)is not int or limit < 1 or not 0<=interval<=3600 or
                any(v is not None and (type(v) is not int or v < low)
                    for v,low in ((max_depth,0),(max_pages,1),(max_children,1),(max_bytes,1)))):
            raise ValueError("invalid crawl bounds")
        self.configure_http_limits(fetch)
        self.recover_redirects()
        self.recover_inventory_fallbacks()
        self.recover_interrupted()
        self.recover_retries()
        from . import source_http_clock
        used=0; blocked=set(); paced=set(); parsed_count=0
        reference_seeds_seen = 0
        admission_waits = []
        # The CLI/watch owns the catalog lock. Each interrupted GET keeps its
        # receipt and receives a new retry task instead of stranding the key.
        deferred = []
        while used<limit and len(deferred)<8:
            with self.db:
                shared_clock = source_http_clock.enabled(self.db)
                if shared_clock or dispatch_admission is not None:
                    self.db.execute("BEGIN IMMEDIATE")
                row = self.choose(providers, max_depth, blocked | paced, families, root_search_only=prefer_root_search,
                                  search_providers=search_providers,detail_providers=detail_providers,max_pages=max_pages,
                                  exclude_tasks=deferred)
                if row is None and prefer_root_search:
                    row = self.choose(providers, max_depth, blocked | paced, families,
                                      search_providers=search_providers,detail_providers=detail_providers,max_pages=max_pages,
                                      exclude_tasks=deferred)
                if row is None:break
                t=json.loads(row["spec"]);tid=row["id"];p=t["provider"];url=endpoint(t)
                if dispatch_admission is not None and not dispatch_admission(self.db, row):
                    deferred.append(tid)
                    admission_waits.append({"provider": p, "action": row["action"], "reason": "shared_dispatch_wait",
                                            "next_epoch": time.time() + 1})
                    continue
                if shared_clock:
                    now = time.time()
                    wait = source_http_clock.reserve(self.db, url, interval, now=now)
                    if wait:
                        paced.add(p)
                        admission_waits.append({"provider": p, "action": "*", "reason": "shared_host_clock",
                                                "next_epoch": now + wait})
                        continue
                changed=self.db.execute("""UPDATE tasks SET state='started' WHERE id=? AND state='queued'
                    AND NOT EXISTS(SELECT 1 FROM catalog_epoch_reservations WHERE task_id=tasks.id)
                    AND NOT EXISTS(SELECT 1 FROM catalog_epoch_holds WHERE task_id=tasks.id)""",(tid,)).rowcount
                if not changed:continue
                self.policy.state("catalog:"+tid,"started")
                last=source_scheduler_stats.last_started(self.db, p)
                self.db.execute("INSERT INTO attempts(task_id,started,status,url,family,provider) VALUES(?,?,?,?,?,?)",
                    (tid,utc(),"started",url,row["family"],p))
            # Enforce a persistent lower bound even when commands are restarted.
            if last and not shared_clock:
                delay=interval-(time.time()-datetime.fromisoformat(last).timestamp())
                if delay>0:sleeper(delay)
                with self.db:
                    self.db.execute("UPDATE attempts SET started=? WHERE task_id=?",(utc(),tid))
            used+=1
            outcome = self.complete_catalog_response(row, fetch_catalog_response(url, fetch, max_bytes),
                                                     max_children=max_children)
            parsed_count += outcome["parsed"]
            reference_seeds_seen += outcome["reference_seeds_seen"]
            if outcome["blocked_provider"]:
                blocked.add(outcome["blocked_provider"])
            if used<limit and not shared_clock:sleeper(interval)
        return {"attempted_this_run":used,"parsed_this_run":parsed_count,"blocked_this_run":sorted(blocked),
                "paced_this_run": sorted(paced),
                "admission_waits": admission_waits,
                "reference_seeds_seen_this_run": reference_seeds_seen,
                **(self.summary() if summarize else {})}
    def summary(self):
        from . import discovery_feedback, source_query_planner
        counts=lambda q:dict(self.db.execute(q).fetchall())
        return {"schema":SCHEMA,"task_states":counts("SELECT state,count(*) FROM tasks GROUP BY state"),
                "attempts_by_provider":counts("SELECT provider,requests FROM catalog_schedule_providers"),
                "attempts_by_family":counts("SELECT family,requests FROM catalog_schedule_families"),
                "source_candidate_states":counts("SELECT state,count(*) FROM source_candidates GROUP BY state"),
                "resource_kinds":counts("SELECT kind,total FROM source_resource_counts WHERE total>0" if self.compact_metadata
                                         else "SELECT json_extract(body,'$.kind'),count(*) FROM resources GROUP BY 1"),
                "unadmitted_proposals":self.db.execute("SELECT count(DISTINCT p.child) FROM proposals p LEFT JOIN tasks t ON t.id=p.child WHERE t.id IS NULL").fetchone()[0],
                "provider_cooldowns":counts("SELECT provider,until_epoch FROM cooldown"),
                "provider_access_waits":[dict(r) for r in self.db.execute("""SELECT c.provider,c.until_epoch AS next_probe_epoch,
                    a.http_status,CASE a.http_status WHEN 401 THEN 'authorization_required' ELSE 'access_denied' END AS reason
                    FROM cooldown c JOIN attempts a ON a.task_id=(SELECT x.task_id FROM attempts x WHERE x.provider=c.provider ORDER BY x.started DESC LIMIT 1)
                    WHERE a.http_status IN (401,403) AND c.until_epoch>?""",(time.time(),))],
                "verified_new_eed":None,"discovery_policy":self.policy.summary(),
                "query_planning":source_query_planner.snapshot(self.db),
                "discovery_feedback":discovery_feedback.summary(self.policy)}
    def export(self,out):
        with new_output(out) as stage, self.export_snapshot():
            self._export(stage)
    def _export(self,out):
        queries={
          "frontier.jsonl":"SELECT * FROM tasks ORDER BY id",
          "attempts.jsonl":"SELECT * FROM attempts ORDER BY started,task_id",
          "edges.jsonl":"SELECT * FROM edges ORDER BY parent,child,relation",
          "observations.jsonl":"SELECT parent,resource_id,locator,body FROM observations ORDER BY parent,locator",
          "source_candidates.jsonl":"SELECT * FROM source_candidates ORDER BY priority DESC,id",
          "source_candidate_witnesses.jsonl":source_candidates.WITNESSES + " ORDER BY w.candidate_id,w.parent,w.resource_id,w.locator",
          "source_candidate_decisions.jsonl":"SELECT * FROM source_candidate_decisions ORDER BY seq",
          "resources.jsonl":"SELECT body FROM resources ORDER BY rank DESC,id",
          "file_review.jsonl":"SELECT body FROM resources WHERE json_extract(body,'$.kind') IN ('file_descriptor','file_locator_hint') ORDER BY rank DESC,id",
          "documents.jsonl":"SELECT * FROM documents ORDER BY id",
          "document_roles.jsonl":"SELECT * FROM source_document_roles ORDER BY document_id",
          "proposals.jsonl":"SELECT p.*,CASE WHEN t.id IS NULL THEN 0 ELSE 1 END AS admitted FROM proposals p LEFT JOIN tasks t ON t.id=p.child ORDER BY p.priority DESC,p.parent,p.child"}
        for table in ("discovery_nodes","discovery_edges","discovery_choices","discovery_batches","discovery_training"):
            queries[table+".jsonl"]="SELECT * FROM "+table
        if self.db.execute("SELECT 1 FROM sqlite_schema WHERE name='source_supply_choices'").fetchone():
            for table in ("source_supply_choices", "source_supply_results"):
                queries[table + ".jsonl"] = "SELECT * FROM " + table + " ORDER BY plan_id"
            queries["source_supply_settlements.jsonl"] = """SELECT p.id AS plan_id,
                json_extract(c.body,'$.chosen') AS operation_id,b.id AS batch_id,b.scope_id,
                b.complete AS scope_complete,b.qualified_count,b.new_count,b.net_eed,t.credit
                FROM source_supply_choices c JOIN source_supply_plans p ON p.id=c.plan_id
                JOIN discovery_training t ON t.node_id='catalog:' || p.task_id
                JOIN discovery_batches b ON b.id=t.batch_id
                WHERE b.prior=0 ORDER BY p.id,b.id"""
        if self.db.execute("SELECT 1 FROM sqlite_schema WHERE name='source_catalog_recoveries' AND type='table'").fetchone():
            queries["catalog_recoveries.jsonl"] = "SELECT * FROM source_catalog_recoveries ORDER BY recovered_at,task_id"
        for name,q in queries.items():
            with (out/name).open("wb") as f:
                for r in self.db.execute(q):
                    d=dict(r)
                    for k in ("spec","body","headers","features","tokens","observation","receipt"):
                        if isinstance(d.get(k),str):d[k]=json.loads(d[k])
                    if name in ("resources.jsonl","file_review.jsonl"):d=d["body"]
                    f.write(canonical(d))
        # A historical reference leads to an evidence check; article metadata
        # never asserts that the cited host responded in the target year.
        with (out / "historical_reference_seeds.jsonl").open("wb") as stream:
            refs = self.db.execute("""SELECT o.resource_id,o.parent,o.locator,o.body,coalesce(a.sha,d.sha) AS sha
                    FROM observations o LEFT JOIN attempts a ON a.task_id=o.parent
                    LEFT JOIN documents d ON d.id=o.parent
                    WHERE json_extract(o.body,'$.kind')='historical_reference_seed'
                    ORDER BY o.resource_id,o.parent,o.locator""")
            def witness(row):
                return {"parent":row["parent"], "locator":row["locator"], "response_sha256":row["sha"]}

            for _, group in groupby(refs, key=lambda r:r["resource_id"]):
                first = next(group)
                entry = json.loads(first["body"])
                stream.write(canonical({**entry, "original_url":entry["url"], "source_original_url":entry["revision_url"],
                                        "locator":"template:"+str(entry["template_ordinal"]),
                                        "witnesses":[witness(first), *(witness(row) for row in group)]}))
            for row in self.db.execute("""SELECT locator,body FROM observations
                    WHERE json_extract(body,'$.kind') IN ('reviewed_html_outlink','optical_member_reference') ORDER BY parent,resource_id,locator"""):
                entry = json.loads(row["body"])
                stream.write(canonical({**entry, "original_url": entry["url"], "locator": row["locator"]}))
        # Each observation retains its own locator, checksum and version even
        # when multiple providers or versions share the same resource identity.
        files = self.db.execute("""SELECT parent,locator,body FROM observations
            WHERE json_extract(body,'$.kind') IN ('file_descriptor','file_locator_hint')
            ORDER BY parent,resource_id,locator""")
        records = ({**json.loads(r["body"]), "parent": r["parent"], "locator": r["locator"]} for r in files)
        precheck = emit_precheck(self.db, records, out)
        report = {**self.summary(), "file_precheck": precheck}
        (out/"report.json").write_bytes(canonical(report))


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self,*args,**kwargs):return None


class ResponseReadError(OSError):
    """A response began but its entity could not be read completely."""
    def __init__(self, code, headers, cause, *, partial=None, reason=None):
        self.code = int(code)
        self.headers = headers
        # _read_chunked wraps completed chunks in one IncompleteRead; its
        # cause retains the unfinished final chunk. Preserve both parts.
        pieces, seen = [], set()
        current = cause
        while isinstance(current, IncompleteRead) and id(current) not in seen:
            seen.add(id(current))
            pieces.append(current.partial)
            current = current.__cause__
        self.partial = b"".join(pieces) if partial is None else partial
        self.reason = type(cause).__name__ if reason is None else reason
        super().__init__(self.reason)


def http_fetcher(user_agent,accept="application/json",max_bytes=None,*,request_seconds=None):
    if not user_agent or any(c in user_agent for c in "\r\n"):raise ValueError("descriptive User-Agent required")
    if max_bytes is not None and (type(max_bytes) is not int or max_bytes < 1):
        raise ValueError("max_bytes must be null or a positive integer")
    if request_seconds is not None and not 0 < request_seconds < float("inf"):
        raise ValueError("request_seconds must be finite and positive")
    from .source_http_transport import BodyReadError, PooledTransport
    transport = PooledTransport(user_agent, accept, max_bytes, request_seconds=request_seconds)
    def fetch(url, *, headers=None):
        try:
            return transport.fetch(url, headers=headers)
        except BodyReadError as error:
            raise ResponseReadError(error.code, error.headers, error.cause,
                                    partial=error.partial, reason=error.reason) from error
    fetch.close = transport.close
    fetch.catalog_limits={
        ("crossref","search"):(1,"https://www.crossref.org/documentation/retrieve-metadata/rest-api/access-and-authentication"),
        ("crossref","detail"):(.2,"https://www.crossref.org/documentation/retrieve-metadata/rest-api/access-and-authentication"),
        ("datacite","*"):(.3 if "@" in user_agent else .6,"https://support.datacite.org/docs/rate-limit"),
        ("zenodo","*"):(1.8,"https://developers.zenodo.org/#rate-limiting"),
        ("zenodo","search"):(2,"https://developers.zenodo.org/#rate-limiting"),
        ("zenodo","detail"):(1.8,"https://developers.zenodo.org/#rate-limiting"),
    }
    return fetch


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--db",required=True,type=Path)
    sub=p.add_subparsers(dest="cmd",required=True)
    init=sub.add_parser("init");init.add_argument("--seeds",type=Path,required=True)
    imp=sub.add_parser("import-document");imp.add_argument("--input",type=Path,required=True)
    imp.add_argument("--format",choices=("html","tei","text","file-descriptors","wikipedia-revisions","ia-search"),required=True);imp.add_argument("--source-url",required=True);imp.add_argument("--family",required=True)
    imp.add_argument("--role",choices=("finding_aid","original"),default="finding_aid",
                     help="Imported pages default to discovery; an original also needs bound time metadata")
    imp.add_argument("--source-scope",type=Path,
                     help="JSON containing source_semantics bound to this original URL and its target period")
    run=sub.add_parser("run");run.add_argument("--providers",choices=PROVIDERS,nargs="+",required=True)
    run.add_argument("--max-requests",type=int,required=True);run.add_argument("--interval",type=float,default=0)
    run.add_argument("--max-depth",type=int);run.add_argument("--max-pages",type=int);run.add_argument("--max-children",type=int)
    run.add_argument("--user-agent",required=True);run.add_argument("--allow-public-catalog",action="store_true",required=True)
    run.add_argument("--policy",type=Path,help="Load a reviewed live ranking policy; persisted for subsequent runs")
    ex=sub.add_parser("export");ex.add_argument("--out",type=Path,required=True)
    bind=sub.add_parser("bind-local",help="Bind the local file census and successful download receipts")
    bind.add_argument("--inventory",type=Path,required=True);bind.add_argument("--root",type=Path,required=True)
    bind.add_argument("--receipt",type=Path,action="append",default=[])
    check=sub.add_parser("check-files",help="Preflight file descriptors offline before acquisition")
    check.add_argument("--input",type=Path,required=True);check.add_argument("--out",type=Path,required=True)
    raw=sub.add_parser("raw");raw.add_argument("--sha256",required=True);raw.add_argument("--out",type=Path,required=True)
    queue=sub.add_parser("source-queue",help="Index retained observations and list source candidates")
    queue.add_argument("--observation-limit",type=int,default=1000)
    queue.add_argument("--limit",type=int,default=50)
    queue.add_argument("--state",choices=source_candidates.STATES,default="pending")
    decision=sub.add_parser("source-decision",help="Record a disposition for an observed source object")
    decision.add_argument("--candidate-id",required=True)
    decision.add_argument("--state",choices=source_candidates.STATES,required=True)
    decision.add_argument("--reason",required=True)
    links=sub.add_parser("import-reviewed-links",help="Queue external links from reviewed HTML in a local Store")
    links.add_argument("--decisions",type=Path,required=True)
    links.add_argument("--store",required=True)
    links.add_argument("--authority",required=True)
    links.add_argument("--catalog",type=Path,help="local result catalog binding approved archive replays")
    links.add_argument("--limit",type=int,default=100,help="decision lines per invocation, up to 1000")
    links.add_argument("--offset",type=int,default=0,help="resume at the reported next byte offset in the same ledger")
    admit=sub.add_parser("admit");admit.add_argument("--proposal-id",required=True)
    sub.add_parser("status")
    a=p.parse_args(argv)
    f=Frontier(a.db,policy=getattr(a,"policy",None));fetch=None
    try:
        if a.cmd=="init":
            with collector_lock(a.db):
                f.init(json.loads(a.seeds.read_text(encoding="utf-8")));result=f.summary()
        elif a.cmd=="import-document":
            with collector_lock(a.db), f.db:
                scope=json.loads(a.source_scope.read_text(encoding="utf-8-sig")) if a.source_scope else None
                doc=f.import_document(a.input,a.format,a.source_url,a.family,role=a.role,source_scope=scope)
            result={"document_id":doc,**f.summary()}
        elif a.cmd=="import-reviewed-links":
            from .reviewed_links import import_reviewed
            with collector_lock(a.db):
                result=import_reviewed(f,a.decisions,a.store,a.authority,catalog_path=a.catalog,offset=a.offset,limit=a.limit)
        elif a.cmd=="source-queue":
            with collector_lock(a.db):
                result=source_candidates.harvest(f,a.observation_limit)
                result["candidates"]=source_candidates.pending(f,a.limit,a.state)
        elif a.cmd=="source-decision":
            with collector_lock(a.db):
                result=source_candidates.set_disposition(f,a.candidate_id,a.state,a.reason)
        elif a.cmd=="admit":
            with collector_lock(a.db):
                f.admit(a.proposal_id);result=f.summary()
        elif a.cmd=="run":
            with catalog_lock(a.db):
                fetch=http_fetcher(a.user_agent)
                result=f.run(providers=a.providers,limit=a.max_requests,interval=a.interval,
                    max_depth=a.max_depth,max_pages=a.max_pages,max_children=a.max_children,fetch=fetch)
        elif a.cmd=="bind-local":
            with collector_lock(a.db):
                result=bind_inventory(f.db,a.inventory,a.root,a.receipt)
        elif a.cmd=="check-files":
            with collector_lock(a.db):
                result=write_precheck(f.db,(row for _,row in jsonl(a.input)),a.out)
        elif a.cmd=="export":
            with collector_lock(a.db):
                f.export(a.out)
            result=json.loads((a.out/"report.json").read_text(encoding="utf-8"))
        elif a.cmd=="raw":
            row=f.db.execute("SELECT bytes FROM bodies WHERE sha=?",(a.sha256,)).fetchone()
            if row is None:raise ValueError("unknown body hash")
            with a.out.open("xb") as out:out.write(row[0])
            result={"sha256":a.sha256,"bytes":len(row[0])}
        else:result=f.summary()
        print(canonical(result).decode(),end="")
    finally:
        try:
            if callable(getattr(fetch,"close",None)):fetch.close()
        finally:f.close()


if __name__=="__main__":main()
