"""Discover independent directories in already-paid public originals, offline.

The returned records are observations, never paid engine requests, host grants
or year evidence. Keep them out of the physical search journal. Replay requires
the parent snapshot; callers must retain it while a dependent is live.
"""
from datetime import datetime, timezone
import json
import logging
import time
from urllib.parse import urlsplit

from . import directory_engine as engine, directory_forager as probe, directory_outcomes as outcomes
from . import directory_pattern as pattern, directory_replay as replay
from .common import decode, fingerprint, require, wire


SCHEMA = "d141.directory-peers.v1"
# Coverage is an index version, independent of the immutable receipt schema.
SCAN = SCHEMA + "/all-observations"


def _historical_bookmark(value):
    """A native link attribute may prioritize discovery. It never dates the child."""
    return (isinstance(value, str) and len(value) in (9, 10) and value.isascii() and value.isdigit()
            and 1996 <= datetime.fromtimestamp(int(value), timezone.utc).year <= 2001)


def links(raw, parent, domain):
    """Use visible literal navigation. Never generate hosts, editions or URL variants."""
    _, page = pattern.content(raw)
    for anchor in page.find("a"):
        href = anchor.attrs.get("href")
        if not isinstance(href, str) or "download" in anchor.attrs or "ping" in anchor.attrs:
            continue
        label = page.text(anchor)[:260]
        if not label or page.find("a", anchor):
            continue
        card = dict(url=href, original=dict(URL=href, Title=label))
        score, reason = probe.assess(card)
        added = anchor.attrs.get("add_date")
        if not score and reason == "no_date_signal" and _historical_bookmark(added):
            score, reason = 6, "parent_bookmark"
        if not score:
            continue
        parts = urlsplit(href)
        site = domain(parts.hostname)
        if not site or site == parent or pattern._REWRITE.search(parts.path):
            continue
        yield dict(card, position=list(anchor.pos), domain=site, add_date=added,
                   score=score, signal=reason)


class PeerSearch:
    """One read snapshot. Refresh at each pass and before admitting any child."""

    def __init__(self, home, indexes, candidates, *, now, known=(), domain=probe.domain, measure=None):
        initial = decode((home / "initial.json").read_bytes())
        self.home, self.now, self.domain = home, now, domain
        self.indexes = indexes
        earlier = home / "earlier-publishers.json"
        hosts = set(initial["hosts"])
        if earlier.is_file():
            hosts.update(json.loads(earlier.read_bytes()))
        work = home / "knowledge-hosts.json"
        if work.is_file():
            prior = decode(work.read_bytes())
            require(prior["schema"] == "d141.historical-hosts.v1" and prior["sources"],
                    "unknown historical publisher index")
            hosts.update(prior["hosts"])
        previous = {domain(h) for h in hosts.union(known)}
        sources = [dict(row) for row in candidates.execute("""
            SELECT p.url,p.domain,p.search,p.card,p.at,o.host,o.provider,o.first_seen
            FROM prospects p JOIN origins o USING(domain)
            WHERE p.search IS NOT NULL AND p.state IN ('paid','no_rule','covered','admitted')""")]
        wanted = {p["search"] for p in sources}
        if measure is not None:
            prior, events = measure
            wanted.update(events)
        view = outcomes.CardIndex(engine.bound_cards(home,indexes),domain,wanted,measure=measure is not None)
        first, roots = view.first, view.roots
        if measure is not None:
            self.totals = view.totals(prior,events)
        self.known = previous.union(first)
        self.previous = previous
        self.first = first
        self.known.update(r[0] for r in candidates.execute("SELECT domain FROM origins"))
        self.parents = {}
        self._issued = set()
        for p in sources:
            site = p["domain"]
            if site in previous or p["provider"] in initial["providers"] or not first.get(site,(0,False))[1]:
                continue
            row, cards = roots[p["search"]]
            if row["engine"] not in engine.ENGINES:
                continue
            require(type(p["card"]) is int and 0 <= p["card"] < len(cards), "invalid peer parent position")
            original = cards[p["card"]]
            require(initial["at"] <= first[site][0] <= row["at"] == p["at"] <= now
                    and probe.address(original) == p["url"]
                    and original["url"] == original["original"].get("URL", original["original"].get("url"))
                    and urlsplit(p["url"]).hostname == p["host"] and domain(p["host"]) == site,
                    "unbound peer parent")
            self.parents[p["url"]] = dict(p, search_sha256=row["sha256"],
                                          first_search=first[site][2], first_sha256=first[site][3],
                                          first_card=first[site][4])

    def check_cards(self, candidates, url):
        """A shared first-sighting map cannot authorize a changed source card."""
        require(url in self.parents, "parent not eligible for resident expansion")
        p = self.parents[url]
        row = candidates.execute("""SELECT p.domain,p.search,p.card,p.at,o.host,o.provider,o.first_seen
            FROM prospects p JOIN origins o USING(domain)
            WHERE p.url=? AND p.state IN ('paid','no_rule','covered','admitted')""",(url,)).fetchone()
        require(row and tuple(row)==tuple(p[k] for k in ("domain","search","card","at","host","provider","first_seen")),
                "changed peer parent identity")
        for i,expected in {(p["search"],p["search_sha256"]), (p["first_search"],p["first_sha256"])}:
            current = next(engine.bound_cards(self.home,self.indexes,i),None)
            require(current and current[0]==i and current[1]["sha256"]==expected,
                    "changed peer source card")

    def issue(self, frontier, url):
        """Bind observation time to the physical response, even on a later re-index."""
        require(url in self.parents, "parent not eligible for resident expansion")
        parent = self.parents[url]
        folder = self.home / "paid"
        path = folder / ("learned-" + fingerprint(url)) / "index.json"
        require(path.resolve().is_relative_to(folder.resolve()) and not path.is_symlink(), "unsafe peer snapshot")
        raw, proof = replay.verified_page(frontier, decode(path.read_bytes()))
        timing = frontier.execute("""SELECT issued,reported FROM discovery_attempts
            WHERE attempt_id=? AND json_extract(cost,'$.requests')>0
            AND json_extract(cost,'$.unknown')=0""",(proof["attempt_id"],)).fetchone()
        require(proof["url"] == url and proof["provider"] == parent["provider"] and timing
                and max(parent["at"],parent["first_seen"]) <= timing[0] <= timing[1] <= self.now,
                "unbound paid parent receipt")
        # Store all relevant positions. The live exclusion set affects
        # ranking only, so learning of another domain cannot alter a receipt.
        packet = dict(schema=SCHEMA, parent=dict(parent), proof=proof, at=timing[1],
                      results=list(links(raw, parent["domain"], self.domain)))
        self._issued.add(fingerprint(packet))
        return packet

    def verify(self, frontier, packet):
        current = self.issue(frontier, packet["parent"]["url"])
        require(wire(current) == wire(packet), "peer position or identity changed")
        return current

    def shortlist(self, packets, *, include_known=False):
        """Rank freshly issued/verified observations; retain earlier independent sightings."""
        best, first = {}, {}
        for packet in packets:
            ref = fingerprint(packet)
            require(ref in self._issued, "peer packet must be issued or verified in this pass")
            for i, card in enumerate(packet["results"]):
                site = card["domain"]
                if not include_known and site in self.known:
                    continue
                at = packet["at"]
                event = (at, ref, i)
                first[site] = min(first.get(site, event), event)
                rank = (-card["score"], at, ref, i)
                if site not in best or rank < best[site][0]:
                    best[site] = (rank, dict(domain=site, url=probe.address(card),
                                             observed=at, packet=ref, card=i, score=card["score"]))
        return [dict(row, first_seen=first[site][0], first_packet=first[site][1], first_card=first[site][2])
                for site, (_, row) in sorted(best.items(), key=lambda pair:pair[1][0])]


def collect(home, indexes, db, hub, *, now, domain=probe.domain, batch=96):
    """Incrementally scan paid originals. Finish the earlier cohort before choosing a first sighting."""
    pending = [r[0] for r in db.execute("""SELECT p.url FROM prospects p
        LEFT JOIN peer_scans s ON s.parent=p.url AND s.version=?
        WHERE p.search IS NOT NULL AND p.state IN ('paid','no_rule','covered','admitted')
        AND s.parent IS NULL ORDER BY p.at,p.url""", (SCAN,))]
    stats = dict(scanned=0, failed=0, pending=len(pending), added=0)
    if not pending:
        retry=db.execute("""SELECT s.parent FROM peer_scans s JOIN prospects p ON p.url=s.parent
            WHERE s.version=? AND s.proposals IS NULL AND p.state IN ('paid','no_rule','covered','admitted')
            ORDER BY s.rowid LIMIT 1""",(SCAN,)).fetchone()
        if not retry:
            return stats
        pending=[retry[0]]
        stats["pending"]=1
    index = probe.peer_view(home, indexes, db, now=now, domain=domain)
    deadline = time.monotonic()+(12 if len(pending)>64 else 5)
    for url in pending[:batch]:
        if time.monotonic() >= deadline or probe.paused() or (home/"DRAIN").exists():
            break
        digest = attempt = sha = reported = None
        proposals = []
        if url in index.parents:
            try:
                packet = index.issue(hub, url)
                digest = fingerprint(packet)
                attempt,sha = packet["proof"]["attempt_id"],packet["proof"]["sha256"]
                reported = packet["at"]
                # Keep the observation even when an engine saw the domain
                # later or a hit arrived between two incremental scans.
                proposals = index.shortlist([packet], include_known=True)
                stats["scanned"] += 1
            except (OSError,ValueError,KeyError,IndexError,TypeError):
                logging.exception("Unusable peer parent")
                digest,attempt,proposals=None,None,None
                stats["failed"] += 1
        db.execute("INSERT OR REPLACE INTO peer_scans VALUES(?,?,?,?,?,?,?)",
                   (url, SCAN, digest, attempt, sha, reported, wire(proposals) if proposals is not None else None))
        stats["pending"] -= 1
    if stats["pending"]:
        return stats
    # Store two immutable edges. A subsequent native hit does not become
    # the first observation or confer its search identity on this queue.
    waiting = {}
    unavailable = index.known.union(r[0] for r in db.execute("SELECT domain FROM peer_links"))
    for parent, raw in db.execute("SELECT parent,proposals FROM peer_scans WHERE version=? AND digest IS NOT NULL",
                                  (SCAN,)):
        for p in json.loads(raw):
            if p["domain"] not in unavailable and parent in index.parents:
                waiting.setdefault(p["domain"], []).append(dict(p,parent=parent))
    for site, options in waiting.items():
        first = min(options,key=lambda p:(p["first_seen"],p["first_packet"],p["first_card"]))
        pick = min(options,key=lambda p:(-p["score"],p["observed"],p["packet"],p["card"]))
        if db.execute("""INSERT OR IGNORE INTO prospects VALUES(?,?,NULL,?,?,?,'new',0,0,'',?)""",
                      (pick["url"],site,pick["card"],pick["score"],pick["observed"],now)).rowcount:
            db.execute("INSERT INTO peer_links VALUES(?,?,?,?,?,?,?,?,?)",
                       (pick["url"],site,pick["parent"],pick["packet"],pick["card"],
                        first["parent"],first["first_packet"],first["first_card"],first["first_seen"]))
            stats["added"] += 1
    return stats


def first_observations(db):
    """Separate discovery from publisher selection. A collision never needs a new probe."""
    first = {}
    for parent, digest, attempt, sha, at, raw in db.execute("""SELECT parent,digest,attempt,sha,
            reported,proposals FROM peer_scans WHERE digest IS NOT NULL"""):
        for card in json.loads(raw):
            require(card["first_packet"] == digest and card["first_seen"] == at,
                    "unbound peer observation")
            site = card["domain"]
            key = (at, digest, card["first_card"])
            if site not in first or key < first[site][0]:
                first[site] = (key,dict(domain=site,first_parent=parent,first_packet=digest,
                                        first_seen=at,first_card=key[2],attempt=attempt,sha256=sha))
    return {site:data for site,(_,data) in first.items()}


def unscanned(db,hub,index,*,initialized=True):
    """Only an earlier paid response from another publisher can change first sighting."""
    done = {row[0] for row in db.execute(
        "SELECT parent FROM peer_scans WHERE version=? AND digest IS NOT NULL",(SCAN,))} if initialized else set()
    pending = {}
    for url, p in index.parents.items():
        if url in done:
            continue
        # Uses the partial (provider, issued) directory_response_history index.
        row = hub.execute("""SELECT min(a.reported) FROM discovery_attempts a
            JOIN discovery_responses d USING(attempt_id)
            WHERE a.provider=? AND a.issued>=? AND a.lane='pages' AND a.node_id='seeder'
            AND a.reason='directory_index_received' AND a.url_sha256=?
            AND a.reported BETWEEN a.issued AND ? AND a.reported<a.expires
            AND json_extract(a.cost,'$.requests')>0 AND json_extract(a.cost,'$.unknown')=0""",
            (p["provider"],max(p["at"],p["first_seen"]),fingerprint(url),index.now)).fetchone()
        if row[0] is not None:
            site = p["domain"]
            pending[site] = min(row[0],pending.get(site,row[0]))
    return pending


def verify_link(home,indexes,db,hub,row,*,now,domain=probe.domain,index=None):
    """Verify first and adopted observations before registry, review and attribution."""
    link = db.execute("SELECT * FROM peer_links WHERE url=?",(row["url"],)).fetchone()
    require(link and row["search"] is None and link["domain"]==row["domain"]
            and link["card"]==row["card"],"unbound peer candidate")
    shared = index is not None
    index = index or PeerSearch(home,indexes,db,now=now,domain=domain)
    require(link["domain"] not in index.previous, "previous peer publisher")
    packets = {}
    result = dict(link)
    for prefix in ("first_", ""):
        parent = link[prefix+"parent"]
        if parent not in packets:
            if shared:
                index.check_cards(db,parent)
            packets[parent] = index.issue(hub,parent)
        packet = packets[parent]
        n = link[prefix+"card"]
        require(fingerprint(packet)==link[prefix+"packet"] and type(n) is int
                and 0<=n<len(packet["results"]) and packet["results"][n]["domain"]==link["domain"],
                "unverified peer position")
        result[prefix+"proof"]=dict(packet["proof"],position=packet["results"][n]["position"],
                                      search=packet["parent"]["search"],card=packet["parent"]["card"],
                                      search_sha256=packet["parent"]["search_sha256"])
        if prefix:
            require(packet["at"]==link["first_seen"],"changed first peer observation")
        else:
            require(link["first_seen"]<=packet["at"]==row["at"] and
                    probe.address(packet["results"][n])==row["url"],"changed peer identity")
    return result
