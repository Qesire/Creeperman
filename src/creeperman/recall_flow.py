"""Bounded streaming scheduler for verified public text archives."""
from __future__ import annotations

import concurrent.futures as futures
import json


def valid_metadata(name, content):
    """A successful response or matching SHA alone cannot establish a usable IA item."""
    try:
        doc = json.loads(content)
    except (ValueError, TypeError):
        return False
    if not isinstance(doc, dict) or not isinstance(doc.get("metadata"), dict):
        return False
    return (doc["metadata"].get("identifier") == name and
            isinstance(doc.get("files"), list) and
            all(isinstance(f, dict) and isinstance(f.get("name"), str) for f in doc["files"]))


class AdaptiveWindow:
    """An explicit larger window grows only on sustained success and shrinks on transport failures."""
    def __init__(self):
        self.limit=3
        self.recent=[]
        self.completed=0

    def observe(self, failure):
        if failure in ('HTTP 403','HTTP 429','HTTP 503'):
            self.limit=0
            return
        if not self.limit:
            return
        self.recent.append(bool(failure))
        self.completed+=1
        self.recent=self.recent[-10:]
        if len(self.recent)>=5 and sum(self.recent[-5:])>=2:
            self.limit=max(2,self.limit-1)
            self.recent.clear()
        elif len(self.recent)==10 and not any(self.recent):
            self.limit=min(5,self.limit+1)
            self.recent.clear()

    def allowed(self, memory_slots):
        return self.limit if memory_slots>=3 else min(self.limit,memory_slots)


def downloads(items, fetch, stopped, *, workers=3, capacity=None):
    """Schedule at most one task per worker, drain accepted requests on a provider stop.

    The input iterator can re-rank each small set of items from live feedback.
    Only the caller writes the source ledger. No HTTP client or credentials are held here.
    """
    if type(workers) is not int or not 1 <= workers <= (5 if callable(capacity) else 3):
        raise ValueError("larger windows require live capacity control")
    queue = iter(items)
    exhausted = False
    with futures.ThreadPoolExecutor(max_workers=workers) as executor:
        pending = {}
        while True:
            while (len(pending) < workers and not exhausted and not stopped()
                   and (capacity is None or len(pending)<capacity())):
                try:
                    item = next(queue)
                except StopIteration:
                    exhausted = True
                    break
                if stopped():
                    break
                pending[executor.submit(fetch, item)] = item
            if not pending:
                return
            done, _ = futures.wait(pending, return_when=futures.FIRST_COMPLETED)
            for task in done:
                item = pending.pop(task)
                yield item, task.result()

