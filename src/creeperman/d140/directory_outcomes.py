"""Read-only projections from search receipts, physical attempts and first publication.

Counts of probe outcomes describe the cohort's current disposition. Event times
are never inferred from a last-update timestamp or a repeated fetch.
"""
from collections import Counter, defaultdict
from decimal import Decimal
from urllib.parse import urlsplit

from .common import decode, require


class CardIndex:
    """One verified stream. Keep only the requested cards and first positions."""

    def __init__(self, receipts, domain, wanted, *, engines_native=None, measure=False):
        if engines_native is None:
            from .directory_engine import ENGINES as engines_native
        self.first, self.roots = {}, {}
        self.channels, self.duplicates, self.engines = {}, Counter(), Counter()
        seen = set()
        for i, row, results in receipts:
            if i in wanted:
                self.roots[i] = row, results
            if measure:
                self.channels[i] = row["engine"]
                self.engines[row["engine"]] += len(results)
            for j, result in enumerate(results):
                url = result["url"]
                if measure:
                    self.duplicates[i] += int(url in seen)
                    seen.add(url)
                try:
                    site = domain(urlsplit(url).hostname)
                except ValueError:
                    continue
                if site:
                    # At equal time, an assisted observation always wins.
                    key = (row["at"], row["engine"] in engines_native, i, row.get("sha256"), j)
                    if site not in self.first or key < self.first[site]:
                        self.first[site] = key

    def totals(self, prior, wanted):
        first = {site:(at, i, self.channels[i]) for site,(at, _, i, _, _) in self.first.items()}
        cards = {i:results for i,(_,results) in self.roots.items() if i in wanted}
        stats = {str(i):dict(new_domains=0, duplicate_urls=self.duplicates[i], unattended_net_eed="0",
                             same_hour_net_eed="0", delayed_net_eed="0") for i in self.channels}
        for site, (_, i, _) in first.items():
            if site not in prior:
                stats[str(i)]["new_domains"] += 1
        return first, cards, stats, dict(self.engines)


def card_totals(receipts, prior, domain, wanted, *, engines_native=None):
    return CardIndex(receipts,domain,wanted,engines_native=engines_native,measure=True).totals(prior,wanted)


def cohorts(db, per_search):
    for i, state, count in db.execute("SELECT search,state,count(*) FROM prospects WHERE search IS NOT NULL GROUP BY search,state"):
        per_search[str(i)].setdefault("prospects", {})[state] = count
    if db.execute("SELECT 1 FROM sqlite_master WHERE name='screening' AND type='table'").fetchone():
        for i, outcomes in db.execute("SELECT n,outcomes FROM screening"):
            per_search[str(i)]["screening"] = {k:len(v) for k,v in decode(outcomes).items()}


def same_hour(credit, start):
    """Use the acceptance clock, including its campaign offset and open right edge."""
    found, published = credit["found"], credit["published"]
    return start <= found <= published and (found-start)//3600 == (published-start)//3600


def activity(hours, queries, per_search, approved, frontier, credits, engines, now):
    """Use receipt time for search events. Later publications retain their discovery cohort."""
    def bucket(at):
        if at is None or at < hours[0]["start"] or at > now:
            return None
        return hours[int((at-hours[0]["start"])//3600)]

    def event(at, key, n=1):
        h = bucket(at)
        if h is not None:
            h["tasks"][key] += n

    for h in hours:
        h.update(channels={}, tasks=Counter(registered=0, claimed=0, delivered=0,
                                          physical_requests=0, physical_bytes=0),
                 discovery_cohort=Counter(), screening=Counter(), transferred_out_eed="0")
    for i, query in enumerate(queries):
        h = bucket(query["at"])
        require(h is not None, "search outside acceptance timeline")
        channel = h["channels"].setdefault(query["engine"], dict(
            receipts=0, results=0, duplicate_urls=0, new_domains=0, modes=Counter(), patterns=Counter()))
        s = per_search[str(i)]
        channel["receipts"] += 1
        channel["results"] += query["count"]
        channel["duplicate_urls"] += s["duplicate_urls"]
        channel["new_domains"] += s["new_domains"]
        channel["modes"][query.get("mode") or "legacy"] += 1
        pattern=query.get("pattern") or "unspecified"
        channel["patterns"]["compact" if pattern.startswith("short-") and not pattern.startswith("short-v1/") else pattern] += 1
        h["discovery_cohort"].update(s.get("prospects", {}))
        h["screening"].update(s.get("screening", {}))
    for key, record in approved.items():
        task = frontier.execute("SELECT enqueued FROM tasks WHERE task_id=?", (key,)).fetchone()
        if not task:
            continue
        event(task[0], "registered")
        stat = per_search[str(record["search"])] if not record.get("peer") else None
        delivered = False
        for n, attempt in enumerate(frontier.execute("""
                SELECT a.issued,a.reported,a.requests,a.bytes,a.outcome='complete'
                    AND a.late=0 AND a.unknown=0 AND a.reported<a.expires AND a.requests>0
                    AND EXISTS(SELECT 1 FROM document_receipts r WHERE r.task_id=a.task_id
                      AND r.attempt_id=a.attempt_id AND r.bytes>0 AND json_extract(r.binding,'$.url')=?)
                FROM attempts a WHERE a.task_id=? ORDER BY a.issued""", (record["url"], key))):
            issued, reported, requests, size, complete = attempt
            event(issued, "claimed" if n == 0 else "retries")
            if reported is None or reported > now:
                continue
            event(reported, "physical_requests", requests or 0)
            event(reported, "physical_bytes", size or 0)
            if stat is not None:
                stat["total_requests"] = stat.get("total_requests", 0) + (requests or 0)
            if complete and not delivered:
                event(reported, "delivered")
                delivered = True
    for credit in credits:
        h = bucket(credit["found"])
        if h is not None and credit["published"] >= h["end"]:
            h["transferred_out_eed"] = str(Decimal(h["transferred_out_eed"]) + Decimal(credit["weight"]))
        if credit["engine"] in engines:
            stat = per_search[str(credit["search"])]
            stat["unattended_net_eed"] = str(Decimal(stat["unattended_net_eed"]) + Decimal(credit["weight"]))
            field = "same_hour_net_eed" if same_hour(credit,hours[0]["start"]) else "delayed_net_eed"
            stat[field] = str(Decimal(stat.get(field,"0")) + Decimal(credit["weight"]))
    for h in hours:
        for channel in h["channels"].values():
            count = channel["results"]
            channel["duplicate_rate"] = channel["duplicate_urls"]/count if count else None
        n = sum(v["receipts"] for k,v in h["channels"].items() if k in engines)
        eed = Decimal(h["unattended_in_hour"]["net_eed"])
        h["resident_search_receipts_per_same_hour_eed"] = str(Decimal(n)/eed) if eed else None


def quarantine(groups, holds, chronology):
    """Keep all causes on a single host/year. Do not debit a key twice."""
    reasons = defaultdict(set)
    for host, year, _, _, _, reason in groups:
        reasons[host, year].add(reason)
    for row in [*holds, *chronology]:
        reasons[row["host"], row["year"]].add(row["reason"])
    return [dict(host=host, year=year, reasons=sorted(values))
            for (host,year),values in sorted(reasons.items())]
