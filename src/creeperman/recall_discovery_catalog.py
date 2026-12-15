"""Derive exact archive collection IDs from pinned catalogue pages, never from lower-case scores."""
import hashlib
import json
import re
from collections import defaultdict
from urllib.parse import parse_qs, urlsplit

from .recall_catalog import expand


def exact_collections(pages, history):
    """Yield the original spelling, distinct pages and an example row for each learned collection.

    A series name may also be synthetic or ambiguous. Only propose a spelling
    present in an eligible document, not a case variation inferred from text.
    """
    groups = defaultdict(dict)
    for raw, receipt in pages:
        digest = hashlib.sha256(raw).hexdigest()
        docs = json.loads(raw)["response"]["docs"]
        for identifier, series, meta in expand([(raw, receipt)], set()):
            if series not in history:
                continue
            position = meta["doc_index"]
            fields = docs[position].get("collection", [])
            if not isinstance(fields, list):
                continue
            for value in fields:
                if (not isinstance(value, str) or not re.fullmatch("[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,200}", value)
                        or value.lower() != series):
                    continue
                groups[series].setdefault(value, {}).setdefault(digest, (position, identifier))
    for series, spellings in sorted(groups.items()):
        for value, support in sorted(spellings.items()):
            digest = sorted(support)[0]
            index, identifier = support[digest]
            yield dict(series=series, collection=value, query_sha256=digest, doc_index=index,
                       identifier=identifier, distinct_pages=len(support), ambiguous=len(spellings)>1)


def validate_collection_search(result, proof, receipt):
    """Bind a single collection query to the actual catalogue ID observed upstream."""
    url = urlsplit(receipt["url"])
    if ((url.scheme, url.netloc, url.path) != ("https", "archive.org", "/advancedsearch.php")
            or hashlib.sha256(result).hexdigest() != receipt["sha256"]):
        raise ValueError("unverified archive search")
    queries = parse_qs(url.query).get("q", [])
    field = re.escape(proof["collection"])
    if len(queries)!=1 or not re.search(r"(?:^|\()collection:" + field + r"(?=\)|$| AND )", queries[0]):
        raise ValueError("collection case or field mismatch")
    docs = json.loads(result)["response"]["docs"]
    if len(docs)!=receipt["count"] or any(proof["collection"] not in d.get("collection", []) for d in docs):
        raise ValueError("incorrect collection membership")
    return len(docs)
