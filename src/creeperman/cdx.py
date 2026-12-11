"""IA CDX transport and legacy bounded discovery for observed hostnames.

Not a complete index scan; no result is ever an assertion of absence.
The collector is single active process per provider budget. No IP rotation.
"""
from __future__ import annotations

import email.utils
import json
import re
import sqlite3
import time
from http.client import HTTPException, IncompleteRead
from datetime import datetime, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, build_opener, HTTPRedirectHandler
from .core import ALL, YEARS, bit, host, timestamp_year, url_host

ENDPOINT = "https://web.archive.org/cdx/search/cdx"
MAX_RESPONSE = 2 * 1024 * 1024
FIELDS = ["timestamp","original","statuscode","mimetype","digest","length"]
QUERY_SCOPE = "cdx-all-responses-20261211-v2"
LEGACY_QUERY_SCOPE = "status200-html-cdx-v1"


def read_archive_response(response, limit):
    """Keep the HTTP outcome even if the response body is interrupted."""
    code = response.status
    state = "received" if code == 200 else ("rate_limited" if code == 429 else "http_error")
    meta = {"state": state, "requests": 1, "http_status": code}
    try:
        body = response.read(limit + 1)
    except IncompleteRead as exc:
        return {**meta, "truncated": True, "error_type": type(exc).__name__}, exc.partial[:limit]
    except (HTTPException, OSError) as exc:
        if code == 200:
            meta["state"] = "transient_failure"
        return {**meta, "truncated": True, "error_type": type(exc).__name__}, None
    headers = getattr(response, "headers", None) or {}
    length = headers.get("Content-Length")
    # read(n) can return early at EOF without raising IncompleteRead.
    incomplete = False
    if length is not None and not headers.get("Transfer-Encoding"):
        try:
            incomplete = int(length) != len(body)
        except (ValueError, TypeError):
            incomplete = True
    return {**meta, "truncated": len(body) > limit or incomplete}, body[:limit]


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class Collector:
    """Persist request pacing/cooldown across same-state-dir restarts.

    Use one active provider collector in the entire deployment, including
    across regions. This SQLite state is not a distributed limiter.
    """
    def __init__(self, state: Path, interval: float, agent: str, *, provider="ia"):
        if not 2.5 <= interval <= 3600 or not agent or "\r" in agent or "\n" in agent:
            raise ValueError("set a descriptive agent and interval >=2.5 seconds")
        if provider not in {"ia", "arquivo"}:
            raise ValueError("unknown provider")
        self.state=state
        self.interval=interval
        self.agent=agent
        self.provider=provider
        self.opener=build_opener(NoRedirect)
        state.parent.mkdir(parents=True, exist_ok=True)
        with sqlite3.connect(state) as db:
            # Older base collectors were IA-only but did not persist that
            # binding. ArchiveCollector already wrote it. Preserve both forms
            # when annual-cdx and legacy online jobs share their pacing state.
            legacy_ia = db.execute("""SELECT 1 FROM sqlite_master WHERE type='table'
                AND name IN ('pace','checkpoint','annual_attempt') LIMIT 1""").fetchone()
            db.execute("CREATE TABLE IF NOT EXISTS collector_binding(id INTEGER PRIMARY KEY, provider TEXT NOT NULL)")
            db.execute("INSERT OR IGNORE INTO collector_binding VALUES(1,?)",
                       ("ia" if legacy_ia else provider,))
            if db.execute("SELECT provider FROM collector_binding WHERE id=1").fetchone()[0] != provider:
                raise ValueError("state file bound to another provider")
            db.execute("CREATE TABLE IF NOT EXISTS pace (id INTEGER PRIMARY KEY, next REAL NOT NULL)")
            db.execute("INSERT OR IGNORE INTO pace VALUES(1,0)")
            db.execute("""CREATE TABLE IF NOT EXISTS checkpoint(
              job_id TEXT, ordinal INTEGER, state TEXT NOT NULL, record TEXT,
              PRIMARY KEY(job_id,ordinal)) WITHOUT ROWID""")

    def start_target(self, job, ordinal):
        with sqlite3.connect(self.state) as db:
            cur=db.execute("INSERT OR IGNORE INTO checkpoint VALUES(?,?,'inflight',NULL)",(job,ordinal))
            if cur.rowcount==1:
                return None
            state,record=db.execute("SELECT state,record FROM checkpoint WHERE job_id=? AND ordinal=?",(job,ordinal)).fetchone()
            if state=="complete":
                return json.loads(record)
            return {"state":"ambiguous_previous_attempt","requests":0}

    def finish_target(self, job, ordinal, record):
        with sqlite3.connect(self.state) as db:
            db.execute("UPDATE checkpoint SET state='complete',record=? WHERE job_id=? AND ordinal=?",
                       (json.dumps(record,sort_keys=True),job,ordinal))

    def reserve(self):
        # Don't make a task sleep through extended cooldown.
        with sqlite3.connect(self.state, timeout=30, isolation_level=None) as db:
            db.execute("BEGIN IMMEDIATE")
            nxt=db.execute("SELECT next FROM pace WHERE id=1").fetchone()[0]
            now=time.time()
            if nxt-now>max(5.0,self.interval):
                db.rollback()
                return False
            due=max(now,nxt)
            db.execute("UPDATE pace SET next=? WHERE id=1",(due+self.interval,))
            db.commit()
        time.sleep(max(0,due-time.time()))
        return True

    def cooldown(self, header):
        delay=60.0
        if header:
            try:
                delay=max(delay,float(header))
            except ValueError:
                try:
                    dt=email.utils.parsedate_to_datetime(header)
                    delay=max(delay,dt.timestamp()-time.time())
                except (ValueError,TypeError,OverflowError):
                    pass
        with sqlite3.connect(self.state) as db:
            db.execute("UPDATE pace SET next=max(next,?) WHERE id=1",(time.time()+delay,))

    def next_request_at(self):
        """Return the persisted provider pacing or cooldown deadline."""
        from contextlib import closing
        with closing(sqlite3.connect(self.state)) as db:
            return db.execute("SELECT next FROM pace WHERE id=1").fetchone()[0]

    def request(self, params):
        if self.provider != "ia":
            raise ValueError("CDX transport requires an IA-bound collector")
        if not self.reserve():
            return {"state":"provider_cooldown","requests":0},None
        url=ENDPOINT+"?"+urlencode(params,doseq=True)
        req=Request(url,headers={"User-Agent":self.agent,"Accept":"application/json",
                                 "Accept-Encoding":"identity"})
        try:
            with self.opener.open(req,timeout=30) as r:
                return read_archive_response(r, MAX_RESPONSE)
        except HTTPError as e:
            with e:
                retry=e.headers.get("Retry-After")
                if e.code in {429,503}:
                    self.cooldown(retry)
                meta, body = read_archive_response(e, MAX_RESPONSE)
                return {**meta, "retry_after": retry}, body
        except (HTTPException,URLError,TimeoutError,OSError) as e:
            return {"state":"transient_failure","requests":1,"error_type":type(e).__name__},None


def query_params(row, *, query_scope=QUERY_SCOPE):
    """Collect exact-host/year records without deciding their evidence class."""
    if query_scope not in (QUERY_SCOPE, LEGACY_QUERY_SCOPE):
        raise ValueError("unsupported CDX query scope")
    h=host(row["hostname"])
    if h!=row["hostname"]:
        raise ValueError("noncanonical target")
    mask=row["target_mask"]
    if type(mask) is not int or not 0<mask<=ALL:
        raise ValueError("invalid year mask")
    original=row.get("original_url")
    if original and url_host(original)!=h:
        raise ValueError("original URL does not identify target")
    years=[y for y in YEARS if mask&bit(y)]
    # Canonical keys may merge www, so ask for original-host filtering
    # and still verify original locally. No collapse or subdomain expansion.
    # A single DNS root dot denotes the same hostname. Keep it in the
    # original capture URL, matching the local url_host normalization.
    pattern=r"(?i)^https?://"+re.escape(h)+r"\.?(?::[0-9]+)?(?:[/\?#]|$).*"
    # Status and MIME are retained source facts. Their acceptance belongs to
    # the source-specific evidence profile, not to an irreversible query filter.
    filters=["original:"+pattern]
    if query_scope == LEGACY_QUERY_SCOPE:
        filters.extend(("statuscode:200", "mimetype:text/html"))
    if len(years) != years[-1] - years[0] + 1:
        # Keep gap years out of the bounded response, where they can use up
        # the row limit before a requested year is reached.
        filters.append("timestamp:^(?:"+"|".join(map(str,years))+")[0-9]{10}$")
    return {"url":original or "http://"+h+"/",
            "matchType":"exact" if original else "host",
            "from":f"{min(years)}0101000000","to":f"{max(years)}1231235959",
            "filter":filters,
            "fl":",".join(FIELDS),"output":"json","gzip":"false",
            "limit":50,"showResumeKey":"true"}


def annual_params(hostname, year):
    """A single calendar year, every path on one exact hostname, one index block per page."""
    if type(year) is not int or year not in YEARS:
        raise ValueError("expected a core target year")
    params = query_params({"hostname": hostname, "target_mask": bit(year)})
    del params["limit"], params["showResumeKey"]
    return {**params, "pageSize": 1}


def interpret(row, body, meta, *, query_scope=QUERY_SCOPE):
    """Retain every matching metadata witness; never auto-qualify."""
    if query_scope not in (QUERY_SCOPE, LEGACY_QUERY_SCOPE):
        raise ValueError("unsupported CDX query scope")
    result={"hostname":row["hostname"],"target_mask":row["target_mask"],
            "query_scope_complete":False,"potential_witnesses":[],
            "witness_mask":0,"qualification":"not_evaluated",
            "resume_key":None,"pagination_state":"not_confirmed",**meta}
    if meta["state"]!="received":
        return result
    if meta.get("truncated"):
        result["state"]="possibly_truncated"
        return result
    try:
        data=json.loads(body)
        if data==[]:
            result["state"]="unresolved_no_match"
            return result
        if not isinstance(data,list) or not data or not isinstance(data[0],list):
            raise ValueError("missing CDX header")
        header=data[0]
        if (not all(isinstance(k, str) for k in header) or len(set(header)) != len(header)
                or not all(k in header for k in FIELDS)):
            raise ValueError("unexpected CDX header")
        rows=data[1:]
        # The documented JSON resumption trailer is [], [opaque_key]. Keep
        # the key for a separately authorized follow-up; its absence does not
        # establish completion of this legacy bounded/multi-year operation.
        if (len(rows)>=2 and rows[-2]==[] and isinstance(rows[-1],list)
                and len(rows[-1])==1 and isinstance(rows[-1][0],str) and rows[-1][0]):
            result["resume_key"]=rows[-1][0]
            result["pagination_state"]="resume_available"
            rows=rows[:-2]
        for vals in rows:
            if not isinstance(vals,list) or len(vals)!=len(header):
                raise ValueError("malformed CDX row")
            r=dict(zip(header,vals))
            year=timestamp_year(r["timestamp"])
            h=url_host(r["original"])
            if not isinstance(r["mimetype"],str) or type(r["statuscode"]) not in (str,int):
                raise ValueError("invalid CDX status or MIME")
            if h!=row["hostname"] or not bit(year)&row["target_mask"]:
                continue
            if query_scope == LEGACY_QUERY_SCOPE and (str(r["statuscode"]) != "200" or r["mimetype"] != "text/html"):
                continue
            result["potential_witnesses"].append(r)
            result["witness_mask"]|=bit(year)
        result["state"]="potential_witness" if result["witness_mask"] else "unresolved_no_match"
    except (ValueError,TypeError,KeyError,AttributeError):
        result.update(state="invalid_response", potential_witnesses=[], witness_mask=0,
                      resume_key=None, pagination_state="not_confirmed")
    return result
