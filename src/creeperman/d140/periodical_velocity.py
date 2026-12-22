"""Recover stalled D112 turns with measured page speed and witnessed web yield.

This is a catalogue selector. An edition containing a URL is a trial signal,
never a dated website, corroboration, a baseline comparison or a net award.
All costs, catalogue filters and page ownership remain with Producer.
"""
from __future__ import annotations

from collections import defaultdict
from contextlib import closing
from dataclasses import dataclass
from functools import lru_cache
import json
import math
from pathlib import Path
import sqlite3
from statistics import median

from . import periodical_balance as balance, periodical_windows as windows
from .common import MIB, decode, digest, fingerprint, require, wire

PREFIX = "yield-d112-"
SCHEMA = "d140.d112.velocity.v1"


@dataclass(frozen=True)
class Signals:
    pin: str
    historical: dict
    years: dict
    closed: dict
    through: int | None


def _stamp(path):
    st = path.stat()
    require(path.is_file() and not path.is_symlink() and st.st_size <= 16*MIB, "invalid series input")
    return st.st_dev, st.st_ino, st.st_size, st.st_ctime_ns, st.st_mtime_ns


@lru_cache(maxsize=2)
def _prior(folder, owner, kind, pin, identity):
    # Recheck the signed input on a replacement, including restored mtime.
    from .series_yield import historical
    source, actual = historical(folder, owner, kind)
    require(actual == pin and identity == _identity(folder, pin), "series projection changed")
    return source["history"], source["years"]


def _identity(folder, pin):
    return _stamp(folder/"series-input.json"), _stamp(folder/("series-"+pin+".json"))


def _closed(path, owner, kind):
    """Read the bounded series-year rollup, never scan trials or original OCR."""
    if not path.is_file() or path.is_symlink():
        return {}, None
    with closing(sqlite3.connect(path.resolve().as_uri()+"?mode=ro", uri=True, timeout=0)) as db:
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        ident = db.execute("SELECT value FROM identity WHERE name='d140.series.v1'").fetchone()
        require(ident and ident[0] == wire([kind, owner]), "unbound series history")
        through = db.execute("SELECT last FROM progress WHERE id=1").fetchone()[0]
        counts = {}
        for series, n, ok, web in db.execute("""SELECT series,sum(attempts),sum(success),sum(url_editions)
                FROM series_history GROUP BY series"""):
            require(n >= ok >= web >= 0, "invalid series counts")
            counts[series] = (n, web)
        return counts, through


def load(path, kind):
    """Only opt in on the existing D140 feedback binding. Unavailable means native scheduling."""
    if path is None:
        return None
    path = Path(path)
    try:
        _stamp(path)
        feed = decode(path.read_bytes())
        if feed.get("schema") != "d140.series.feedback.v1" or feed["data_kind"] != kind:
            return None
        owner, pin = digest(feed["authority"]), digest(feed["prior"])
        folder = path.parent
        history, years = _prior(folder, owner, kind, pin, _identity(folder, pin))
        try:
            closed, through = _closed(folder/"series.sqlite", owner, kind)
        except sqlite3.OperationalError:
            # A cache rebuild or an older deployment must not stall discovery.
            closed, through = {}, None
        return Signals(pin, history, years, closed, through)
    except (OSError, ValueError, TypeError, KeyError, AttributeError, sqlite3.Error):
        return None


def _potential(program, signals, seed, annual, live, stock):
    """Pool at most one historical rate with the real D140 attempts, failures included."""
    previous = (seed or {}).get("history", {})
    output = {}
    for name in set(signals.historical) | set(signals.closed) | set(previous) | set(annual) | set(live):
        if not isinstance(name, str) or not program.valid_series(name):
            continue
        past = signals.historical.get(name, {})
        old, positive = past.get("attempts", 0), past.get("url_editions", 0)
        n, web = signals.closed.get(name, (0, 0))
        if not (0 <= positive <= old and 0 <= web <= n):
            continue
        # D112 seed and rolling feed count URLs, not URL-bearing editions.
        # Treat them as a presence flag only, never add them as independent trials.
        seed_hit = bool(previous.get(name, (0, 0, 0))[2])
        recent_hit = bool(live.get(name, {}).get("urls"))
        awarded = bool(annual.get(name, {}).get("host_years"))
        if not (positive or web or seed_hit or recent_hit or awarded):
            continue
        prior = positive/(old+1) if positive else int(seed_hit or recent_hit or awarded)/(old+1)
        rate = (web + prior)/(n+1)
        merit = rate * math.log1p(1 + positive + web) / (1+stock.get(name, 0))
        output[name] = (merit, awarded, dict(history_attempts=old, history_url_editions=positive,
                         attempts=n, url_editions=web, seed_url=seed_hit, recent_url=recent_hit,
                         has_annual=awarded, stock=stock.get(name, 0)))
    return output


def _trend(rows):
    """Newest paid response has the most influence. Misses consume real seconds."""
    rows = sorted((r for r in rows if r["elapsed"] is not None and r["elapsed"] > 0),
                  key=lambda r: -r["id"])
    if not rows:
        return None
    weighted, seconds = 0., 0.
    for rank, row in enumerate(rows, 1):
        # Telescoping weights. No wall-clock cutoff or new minimum sample.
        weighted += row["added"] / (rank*(rank+1))
        seconds += row["elapsed"] / (rank*(rank+1))
    return dict(pages=len(rows), last=rows[0]["id"], added=sum(r["added"] for r in rows),
                elapsed=round(sum(r["elapsed"] for r in rows), 6), per_second=round(weighted/seconds, 9))


def _priced(db, history, names_by_query, rates):
    """Price actual single selectors and explicitly counted issue series separately.

    A group that returned zero admitted editions has no productive members.
    A positive group's top three summarize only those three named series.
    Its other members have unknown contributions, never an imputed zero.
    """
    observed = defaultdict(list)
    issued = {}
    for query, pages in history.items():
        names = names_by_query.get(query, ())
        for row in pages.values():
            if row["total"] is None or not balance._observed(row):
                continue
            if row["added"]:
                issued[row["id"]] = row
            if len(names) == 1 or not row["added"]:
                for name in names:
                    if name in rates:
                        observed[name].append(row)
    samples = defaultdict(list)
    if issued:
        # The payload is bounded by D112's top-three summary. Do not scan
        # individual catalogue items, observations, reviews or original files.
        for i, raw in db.execute("""SELECT id,CASE WHEN json_type(diagnostics,'$.top')='array'
                THEN json_extract(diagnostics,'$.top') END FROM searches
                WHERE state='ok' AND total>0 AND total=sent AND json_valid(diagnostics)"""):
            row = issued.get(i)
            if not row or not raw:
                continue
            top = json.loads(raw)
            if not (isinstance(top, list) and all(
                    isinstance(pair, list) and len(pair) == 2 and isinstance(pair[0], str)
                    and type(pair[1]) is int and pair[1] > 0 for pair in top)
                    and sum(pair[1] for pair in top) <= row["added"]
                    and len({name for name, _ in top}) == len(top)):
                continue
            for name, count in top:
                if name in rates:
                    samples[name].append(dict(id=i, elapsed=row["elapsed"], added=count))
    trends = {}
    for name in rates:
        # An exact selector's observed dry runs take precedence over an
        # incidental admission under another collection or broad query.
        values = observed.get(name) or samples.get(name)
        trend = values and _trend(values)
        if trend:
            trend["basis"] = "selector" if name in observed else "named_issues"
            trends[name] = trend
    positive = [t["per_second"] for t in trends.values() if t["per_second"]]
    reference = median(positive) if positive else None
    for name, trend in trends.items():
        merit, awarded, evidence = rates[name]
        if trend["per_second"]:
            weight = math.log2(1+trend["per_second"]/reference)
        else:
            weight = 1/(1+trend["pages"])
        rates[name] = (merit * weight, awarded, dict(evidence, trend=trend))
    return reference


def _continuations(program, history, attempted, names_by_query, rates, seen):
    for query, pages in history.items():
        names = names_by_query.get(query)
        if not names:
            continue
        useful = [name for name in names if name in rates]
        if not useful:
            continue
        n = max(pages)
        row = pages[n]
        expression = query[len(program.CONSTRAINT):]
        year = int(expression[5:9]) if expression.startswith("year:") else None
        if (n >= windows._WINDOW or n != len(pages) or not row["added"] or not row["topic"]
                or row["received"] != windows._ROWS or not row["found"] or not balance._observed(row)
                or (query, n+1) in attempted or ((names, year), n+1) in seen):
            continue
        remaining = min(windows._ROWS, row["found"] - windows._ROWS*n)
        if remaining <= 0:
            continue
        trend = _trend(r for r in pages.values() if balance._observed(r))
        if not trend or not trend["per_second"]:
            continue
        signal = max(useful, key=lambda name: (rates[name][:2], name))
        # The remaining tail and observed issue URL potential are both
        # discounted. The measured HTTP rate remains separately inspectable.
        speed = trend["per_second"] * remaining/windows._ROWS
        merit = speed * rates[signal][0]
        yield (-merit, -speed, query), (row["topic"], query, n+1, dict(
            mode="follow", series=signal, evidence=rates[signal][2], parent=row["id"],
            remaining=remaining, trend=trend))


def _groups(program, rates, signals, attempted_years, whole, complete, prior_group):
    """Reuse the frozen ranked64 generator's grouping and spelling.

    A new whole-range group is allowed only for never-targeted series.
    For partially covered groups use the original returns106 year selector.
    A failed or paid group cannot be disguised by reordering the next group.
    """
    whole_rates = {}
    yearly = defaultdict(dict)
    for name, (merit, awarded, _) in rates.items():
        if name in prior_group:
            continue
        untried = [year for year in balance._YEARS if (name, year) not in complete
                   and (name, year) not in attempted_years]
        if not untried:
            continue
        score = merit + int(awarded)
        if name not in whole and len(untried) == len(balance._YEARS):
            whole_rates[name] = score
        else:
            assigned = signals.years.get(name, {})
            year = min(untried, key=lambda y: (assigned.get(str(y), 0), -y))
            yearly[year][name] = score
    for year, values in [(None, whole_rates), *sorted(yearly.items())]:
        for _, query, _ in program.focus("ranked", values, set()):
            # Read only the exact syntax returned by the pinned generator.
            names = query[len(program.CONSTRAINT+"collection:("):-1].split(" OR ")
            if not names or not all(name in values for name in names):
                continue
            if year is not None:
                quoted = " OR ".join(f'"{name}"' for name in names)
                query = program.CONSTRAINT+f"year:{year} AND collection:({quoted})"
            if len(query) > 3200:
                continue
            # A whole group can yield many useful issues on one grant.
            score = math.fsum(values[name] for name in names)
            leader = names[0]
            yield (-score, query), (PREFIX+fingerprint(query)[:20], query, 1, dict(
                mode="series" if year is None else "year", series=leader, members=names,
                year=year, evidence=rates[leader][2]))


def plan(program, db, ordinary, history, attempted, complete, *, direct, signals, seed, annual, live, stock):
    """Reallocate a genuinely dry turn. Never replace a retriable choice or a paid response."""
    if not signals:
        return None
    stalled = None
    if ordinary:
        query, n = program.parse(ordinary[1])
        if (query, n) in attempted:
            return None
        scope = balance._scope(query[len(program.CONSTRAINT):])
        if scope:
            stalled = balance._dry(program, history, scope)
        if not stalled:
            return None
    rates = _potential(program, signals, seed, annual, live, stock)
    if stalled:
        # A dry nested window must not return as a whole-collection alias.
        rates.pop(stalled["collection"], None)
    whole, attempted_years, prior_group, seen = set(), set(), set(), set()
    names_by_query = {}
    for query, n in attempted:
        expression = query[len(program.CONSTRAINT):]
        entries = tuple(direct(expression))
        if not entries:
            continue
        names = tuple(sorted({name for name, _ in entries}))
        # Include the exact year in the page-equivalence key.
        key = (names, entries[0][1] if expression.startswith("year:") else None)
        names_by_query[query] = names
        seen.add((key, n))
        if n != 1:
            continue
        if expression.startswith("year:"):
            attempted_years.update(entries)
        else:
            whole.update(names)
            first = history.get(query, {}).get(1)
            if not first or (first["topic"] or "").startswith(PREFIX):
                prior_group.update(names)
    if ordinary and query_key(program, ordinary, direct) in seen:
        return None
    reference = _priced(db, history, names_by_query, rates)
    follow = list(_continuations(program, history, attempted, names_by_query, rates, seen))
    groups = [] if follow else list(_groups(program, rates, signals, attempted_years, whole,
                                             complete, prior_group))
    if not follow and not groups:
        return None
    _, (topic, query, page, info) = min(follow or groups, key=lambda candidate: candidate[0])
    details = dict(schema=SCHEMA, prior=signals.pin, closed_through=signals.through,
                   alternatives=len(follow or groups), reference_per_second=reference, **info)
    if stalled:
        details["dry"] = stalled
    return topic, query, page, details


def query_key(program, ordinary, direct):
    link, n = program.parse(ordinary[1])
    expr = link[len(program.CONSTRAINT):]
    pairs = tuple(direct(expr))
    if not pairs:
        return None
    names = tuple(sorted({name for name, _ in pairs}))
    return (names, pairs[0][1] if expr.startswith("year:") else None), n
