"""Import public Finnish registry grant-year observations into an offline recall inbox."""
import argparse
from datetime import datetime
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import tempfile
from urllib.parse import parse_qs, urlencode, urlsplit
from urllib.request import urlopen
import time

from creeperman.baseline_index import BaselineIndex
from creeperman.core import YEARS, audit_binding, bit, canonical
from creeperman.year_masks import baseline_masks, years_of


ENDPOINT = "https://odata.domain.fi/odata/Domains"
QUERY = {"$select": "Name,GrantDate",
         "$filter": "GrantDate ge 1996-01-01T00:00:00+02:00 and GrantDate lt 2002-01-01T00:00:00+02:00",
         "$count": "true", "$orderby": "Name"}
START = ENDPOINT + "?" + urlencode(QUERY)


def atomic(path, data):
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as fd:
        tmp = Path(fd.name)
        fd.write(data)
    try:
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


def check_url(url, offset):
    query = dict(QUERY)
    if offset:
        query["$skip"] = str(offset)
    if (not url.startswith(ENDPOINT + "?") or urlsplit(url).fragment
            or parse_qs(urlsplit(url).query, keep_blank_values=True) != {k: [v] for k, v in query.items()}):
        raise ValueError("unexpected registry page or projection")


def read_source(root, *, fetch=False):
    """Fail closed on page drift. Retain only Name and GrantDate, never contact fields."""
    manifest_path = root / "sources.json"
    if fetch:
        root.mkdir(exist_ok=True, parents=True)
        if any(root.iterdir()):
            raise ValueError("fetch requires an empty directory for a new snapshot")
    saved = [] if fetch else json.loads(manifest_path.read_bytes())
    manifest, rows, names = [], [], set()
    url, count = START, None
    while url:
        i = len(manifest)
        check_url(url, len(rows))
        path = root / f"{i:04}.json"
        if fetch:
            if i:
                time.sleep(1)
            with urlopen(url, timeout=45) as res:
                check_url(res.geturl(), len(rows))
                raw = res.read(2 << 20)
        else:
            raw = path.read_bytes()
        page = json.loads(raw)
        items = page["value"]
        digest = hashlib.sha256(raw).hexdigest()
        entry = dict(page=path.name, url=url, sha256=digest, count=len(items))
        if not fetch and (i >= len(saved) or saved[i] != entry):
            raise ValueError("page digest, count or locator mismatch")
        if count is None:
            count = page["@odata.count"]
        if (count != page["@odata.count"] or not items or len(rows) + len(items) > count
                or not 0 < count <= 1000000):
            raise ValueError("inconsistent registry count")
        for j, obj in enumerate(items):
            if set(obj) != {"Name", "GrantDate"}:
                raise ValueError("unexpected source fields")
            name, date = obj["Name"], obj["GrantDate"]
            stamp = datetime.fromisoformat(date)
            if (not re.fullmatch(r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?", name)
                    or stamp.tzinfo is None or stamp.year not in YEARS or name.lower() in names):
                raise ValueError("unexpected name, year, timezone or duplicate label")
            names.add(name.lower())
            rows.append(dict(hostname=name.lower()+".fi", year=stamp.year, field_date=date, raw_field=name,
                             source_url=url, sha256=digest, locator=f"$.value[{j}]",
                             year_basis="Registry GrantDate, local calendar year; Name is the label under .fi",
                             placement="registry_grant_date", role="registration", source_family="traficom",
                             evidence="registration_date", status="unreviewed"))
        if fetch:
            atomic(path, raw)
        manifest.append(entry)
        url = page.get("@odata.nextLink")
    if len(rows) != count or (not fetch and len(manifest) != len(saved)):
        raise ValueError("incomplete registry snapshot")
    if fetch:
        atomic(manifest_path, canonical(manifest))
    return rows


def emit(rows, masks, inbox):
    """The cloud rechecks B and the latest A before including a candidate."""
    inbox.mkdir(exist_ok=True, parents=True)
    out = [dict(r, years_in_baseline=list(years_of(masks[r["hostname"]]))) for r in rows
           if not masks[r["hostname"]] & bit(r["year"])]
    payload = b"".join(map(canonical, out))
    digest = hashlib.sha256(payload).hexdigest()
    if out:
        dest = inbox / (digest + ".jsonl.gz")
        if not dest.exists():
            atomic(dest, gzip.compress(payload, mtime=0))
        if gzip.decompress(dest.read_bytes()) != payload:
            raise ValueError("inbox verification failed")
    return dict(registry=len(rows), outside_baseline=len(out), digest=digest if out else None)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    for k in ("source", "inbox", "baseline", "audit", "model", "cache"):
        ap.add_argument("--"+k, type=Path, required=True)
    ap.add_argument("--fetch", action="store_true", help="download to a new directory instead of verifying saved pages")
    opts = ap.parse_args()
    binding, annual = audit_binding(opts.audit, opts.model)
    rows = read_source(opts.source, fetch=opts.fetch)
    with BaselineIndex(opts.baseline, annual, opts.cache) as idx:
        masks = baseline_masks(idx, (r["hostname"] for r in rows))
        idx.verify_sources()
    print(json.dumps(dict(binding=binding["id"], **emit(rows, masks, opts.inbox))))


if __name__ == "__main__":
    main()
