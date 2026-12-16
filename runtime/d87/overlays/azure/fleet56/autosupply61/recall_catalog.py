"""Re-use signed-off local IA search results. Only a later item fetch can date a mention."""
from __future__ import annotations
import hashlib
import json
import re


_ID = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,200}")
_YEAR = re.compile(r"(199[6-9]|200[01])(?:$|[-T /])")
_GENERIC = frozenset("texts americana magazine_rack periodicals newsletters computernewsletters "
                     "computermagazines computermagazinesmisc gamemagazines gamemagazinesmisc "
                     "videogamemagazines videogamemagazinesmisc collection".split())


def _series(row):
    for value in row.get("collection") or ():
        if (isinstance(value, str) and value.lower() not in _GENERIC
                and not value.startswith(("fav-", "additional_")) and _ID.fullmatch(value)):
            return value.lower()
    prefix = re.split(r"[0-9]", row["identifier"].lower())[0].strip("_-.")[:36]
    return "ia-" + (prefix if len(prefix) > 2 else "misc")


def expand(catalogues, excluded):
    """Return a distinct ordered plan plus the position of every source in its search result."""
    taken = {name.casefold() for name in excluded}
    for raw, receipt in catalogues:
        sha = hashlib.sha256(raw).hexdigest()
        if (sha != receipt.get("sha256") or not receipt.get("url", "").startswith(
                "https://archive.org/advancedsearch.php?")):
            raise ValueError("unverified catalogue")
        page = json.loads(raw)["response"]
        docs = page["docs"]
        if "count" in receipt and receipt["count"] != len(docs):
            raise ValueError("catalogue count")
        for index, row in enumerate(docs):
            ident = row.get("identifier")
            if (not isinstance(ident, str) or not _ID.fullmatch(ident) or ident.endswith(".")
                    or ident.casefold() in taken or ident.lower().endswith("_images")
                    or ident.split(".")[0].upper() in {"CON", "AUX", "NUL", "PRN"}
                    or re.fullmatch(r"(?:lpt|com)[1-9]", ident.split(".")[0], re.I)):
                continue
            if (row.get("access-restricted-item") in ("true", "1", True) or row.get("is_dark")
                    or set(row.get("collection") or ()) & {"inlibrary", "printdisabled"}):
                continue
            hit = _YEAR.match(str(row.get("date", "")))
            if not hit or str(row.get("year", hit[1])) != hit[1]:
                continue
            taken.add(ident.casefold())
            series = _series(row)
            # Retain search provenance, not the full collection vector or uploader fields.
            yield (ident, series, dict(year=int(hit[1]), date=row["date"], query_sha256=sha,
                                      query_url=receipt["url"], doc_index=index))


def timeout_recovery(attempts, prior_logs, now, minimum_delay=1800):
    """Retry transport timeouts only. Provider refusal, throttling or a newer attempt wins."""
    if minimum_delay < 1:
        raise ValueError("invalid delay")
    last = {}
    for event in attempts:
        name = event["id"]
        if name not in last or event["at"] >= last[name]["at"]:
            last[name] = event
    observed = set()
    for line in prior_logs:
        fields = line.split()
        if len(fields) == 2 and fields[1] == "ReadTimeout" and fields[0].endswith((".meta", ".ocr")):
            observed.add(fields[0].rsplit(".", 1)[0])
        elif len(fields) == 3 and fields[1] == "response":
            observed.discard(fields[0].rsplit(".", 1)[0])
    return {name for name, event in last.items()
            if not event.get("complete", True) and event["at"] + minimum_delay <= now and
            (event.get("failure") == "ReadTimeout" or (
                "failure" not in event and name in observed and event.get("rule") == "parallel-v2"))}


def read_timeout(recovered):
    return 25 if recovered else 12

