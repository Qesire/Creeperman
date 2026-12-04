"""Explicit target scope for synthetic source tasks that exercise other logic.

Call this only for an intentionally relevant fixture. Tests of missing or bad
scope leave the task unchanged; no runtime admission function is patched.
"""
from creeperman.source_semantics import describe


def target_task(task, *, coverage="1996/2001", purpose=None):
    result = dict(task)
    url = result.get("url") or result.get("source_url")
    if not isinstance(url, str) or not url:
        raise ValueError("synthetic target task needs its actual source URL")
    if purpose is not None:
        result["source_role"] = purpose
    else:
        result.setdefault("source_role", "original")
    result.setdefault("source_semantics", describe({
        "kind": "file_descriptor", "identity": url, "url": url,
        "metadata_locator": "synthetic-fixture:target-scope:" + str(result.get("source_id") or url),
        "temporalCoverage": coverage,
    }))
    return result
