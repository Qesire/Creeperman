"""Add witnessed, ranked search partitions to an existing publisher checkpoint.

No networking, no approval and no extra proof categories. A chapter suggests
query text only. The regular publisher parser still has to bind every URL
row to its own named, dated edition. A query never supplies a year.
"""
from __future__ import annotations

from collections import defaultdict
from fractions import Fraction
from html import unescape
import re

from . import publisher_directories as pd, publisher_discovery as dc
from .common import digest, fingerprint, require

CATEGORIES = pd.PRINT + "/about/searchable-categories"
CATALOG = pd.PRINT + "/books"
SCHEMA = "d140.publisher-partitions.v1"


def _fragments(language, label):
    """Use words literally present in the final heading, never guessed lot IDs."""
    leaf = label.rsplit("|", 1)[-1].strip()
    if language == "zh":
        words = re.split(r"--|[、•，,／/·]|与|及|和", leaf)
        skip = {"行业", "中国", "外国", "其他", "综合", "海外", "其它", "一般", "相关"}
        return [w for w in words if re.fullmatch("[一-鿿]{2,8}", w) and w not in skip]
    if language == "ja":
        return [w for w in leaf.split("・") if re.fullmatch("[一-鿿ぁ-んァ-ヶー]{2,10}", w)
                and w not in {"総合", "その他"}]
    if language == "es":
        return [w for w in re.findall(r"[^\W\d_]{5,}", leaf)
                if w.casefold() not in {"otros", "través", "generales", "mejores", "general"}]
    return []  # No additional vocabulary defined for other languages.


def headings(load):
    """Return a reproducible reverse index from term to exact title and category."""
    home, catalog, raw = (load("print", u) for u in (dc.HOME, CATALOG, CATEGORIES))
    require(home and catalog and raw, "missing publisher sources")
    form = dc._form(pd._Page(home))
    books = pd.books(CATALOG, catalog)
    page = pd._Page(catalog)
    languages = {}
    for row in page.rows():
        names = [page.text(t) for t in page.find("b", row)]
        if len(names) == 1 and names[0] in books:
            labels = [page.text(t)[10:].split("-")[0] for t in page.find("span", row)
                      if page.text(t).startswith("Language: ")]
            require(len(labels) == 1 and names[0] not in languages, "ambiguous edition language")
            languages[names[0]] = labels[0]
    require(pd._Page(raw).title() == "Searchable categories - pastinter.net directory",
            "wrong categories page")
    terms, titles, source = defaultdict(list), {}, None
    for i, line in enumerate(raw.decode("utf-8").splitlines(), 1):
        line = unescape(line.strip())
        if not line.startswith("<li>"):
            continue
        if not line.endswith("</li>"):
            source = line[4:].strip()
            require(source and source not in titles, "ambiguous chapter source")
            titles[source] = 0
            continue
        label = line[4:-5].strip()
        require(source and label and "<" not in label, "malformed chapter")
        titles[source] += 1
        lang = languages.get(source)
        if lang not in form["languages"]:
            continue
        for word in dict.fromkeys(_fragments(lang, label)):
            terms[lang, word.casefold()].append(dict(term=word, line=i, label=label, title=source))
    require(terms, "no searchable edition")
    return dict(home=dc._sha(home), catalog=dc._sha(catalog), categories=dc._sha(raw),
                sections=titles, editions={k: books[k] for k in titles if k in books}), terms


def evidence_scores(rows, paid, terms):
    """Smooth retained marginal yield. Units are 1/10000 EED per paid host-year.

    Repeated hits or multiple in-book references cannot multiply their weight.
    'rows' is an offline projection of verified directory rows with page IDs.
    No returned value is a booking, a newly awarded record or a provider limit.
    """
    labels, anchors = defaultdict(set), defaultdict(set)
    for item in rows:
        labels[item["id"]].update(item["labels"])
        anchors[item["id"]].add((item["year"], item["host"]))
    result = {}
    for term in terms:
        ids = [i for i, texts in labels.items() if any(term in s for s in texts)]
        keys = {k for i in ids for k in anchors[i]}
        matched = keys & paid.keys()
        require(all(type(paid[k]) is int and paid[k] >= 0 for k in matched), "bad award units")
        result[term] = dict(ids=len(ids), keys=len(keys), paid=len(matched), units=sum(paid[k] for k in matched))
    return result


def density(row):
    signal = row["signal"]
    return Fraction(signal["units"] + 5000, signal["keys"] + 12)


def ranked(row):
    signal = row["signal"]
    return (not signal["paid"], not signal["keys"], -density(row), -signal["paid"], row["url"])


def proposal(source, terms, scores):
    """Freeze term priority separately from receipt-verified settlement data."""
    queries = []
    for (lang, _), refs in terms.items():
        term = refs[0]["term"]
        signal = scores.get((lang, term), dict(ids=0, keys=0, paid=0, units=0))
        require(set(signal) == {"ids", "keys", "paid", "units"}
                and all(type(v) is int and v >= 0 for v in signal.values())
                and signal["paid"] <= signal["keys"]
                and bool(signal["ids"]) == bool(signal["keys"])
                and (signal["paid"] or signal["units"] == 0), "invalid support")
        queries.append(dict(language=lang, term=term, url=dc.query(term, lang), signal=signal, refs=refs))
    out = dict(schema=SCHEMA, source=source, queries=sorted(queries, key=ranked))
    return dict(out, digest=fingerprint(out))


def verify(proposed, load, *, expected):
    """Require an externally pinned ranking and recompute every chapter witness."""
    require(digest(expected) == proposed["digest"] == dc._hash(proposed), "changed ranking")
    source, terms = headings(load)
    scores = {(row["language"], row["term"]): row["signal"] for row in proposed["queries"]}
    require(proposed == proposal(source, terms, scores), "different edition or query")
    return proposed


def candidates(state, proposed, *, languages=("zh",), supported_only=False):
    seen = {(q["language"], q["term"].casefold()) for q in state["plan"]["searches"]}
    return [q for q in proposed["queries"] if q["language"] in languages
            and (q["language"], q["term"].casefold()) not in seen
            and (not supported_only or q["signal"]["keys"])]


def extend(state, load, additions):
    """Append search roots only. Call discover(..., previous=returned) before issuing.

    Reuse page summaries under an unchanged plan for earlier partitions. The
    normal discover pass still verifies every retained byte digest and edge,
    including any pages received after the old checkpoint was written.
    """
    dc.verify(state)
    by_url = {q["url"] for q in state["plan"]["searches"]}
    keys = {(q["language"], q["term"].casefold()) for q in state["plan"]["searches"]}
    extra = []
    for q in additions:
        lang, word = q["language"], q["term"]
        require(q["url"] == dc.query(word, lang), "non-canonical search")
        key = lang, word.casefold()
        if key not in keys:
            extra.append(dict(language=lang, term=word, url=q["url"]))
            keys.add(key)
    if not extra:
        return state
    forms = [p for p in state["pages"].values() if p["kind"] == "form"]
    require(len(forms) == 1 and forms[0]["url"] == dc.HOME, "missing search form")
    form = forms[0]
    raw = load("print", dc.HOME)
    require(raw and dc._sha(raw) == form["sha256"] and dc._parse(form, raw, state["plan"]) == form["data"],
            "changed search form")
    require(all(q["language"] in form["data"]["languages"] for q in extra), "unavailable search language")
    plan = dict(state["plan"], searches=state["plan"]["searches"] + extra)
    children = [task for task in dc._follow(plan, form) if task["url"] not in by_url]
    require(len(children) == len(extra), "unexpected children")
    merged = dict(state, plan=plan, pending=state["pending"] + children)
    merged["digest"] = dc._hash(merged)
    return dc.verify(merged)
