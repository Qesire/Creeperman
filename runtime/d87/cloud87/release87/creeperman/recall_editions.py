"""Dates attached to a publication stay separate from target-site activity."""
import ast
import re
from datetime import date, datetime

_CORE = re.compile(r"\b(199[6-9]|200[01])\b")
_COMPACT = re.compile(r"(199[6-9]|200[01])([0-9]{2})([0-9]{2})?")
_NUMERIC = re.compile(r"([0-9]{1,4})\s*([./:-])\s*([0-9]{1,4})(?:\s*\2\s*([0-9]{1,4}))?")
_TIME = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}[Tt ][0-9]{2}:[0-9]{2}.*")
_ID_YEAR = re.compile(r"(?<![0-9])(19[89][0-9]|20[0-2][0-9])(?![0-9])")

# Public volume/Year fields at https://archive.org/details/<identifier>.
# The date "2000" describes the catalogue series. These three volumes are later.
LATE_VOLUMES = {
    'directoryofalber2008albe': ('May - 2008', '3e4ed2a2af532d30b43b5b2015278306bb61fa86f553c774f38467ff89571b23'),
    'directoryofalber2009albe': ('May - 2009', 'f05730e251224f39dda78a5f37e889c52f0e9e122c7524c40fdacc02958e2241'),
    'directoryofalber2010albe': ('May - 2010', '435bf4bacdf43716f347455e226245b918e179659912f9e3742dbc915315125f'),
}


def outside_period(row):
    value = LATE_VOLUMES.get(row.get('edition'))
    return bool(value and row.get('sha256') == value[1])


def issue_year(raw):
    """Return the unique publication year of valid catalogue dates only."""
    text = str(raw).strip()
    # Older metadata clients stringify the list, including repeated year values.
    if text.startswith(("[", "(")) and text.endswith(("]", ")")):
        inside = text[1:-1].strip()
        if inside.startswith(("'", '"')) or re.fullmatch(r"[0-9]{4}(?:,\s*[0-9]{4})+", inside):
            try:
                values = ast.literal_eval(text)
            except (ValueError, SyntaxError):
                return None
            if not isinstance(values, (list, tuple)) or not all(type(v) in (str, int) for v in values):
                return None
            years = {issue_year(v) for v in values}
            return years.pop() if len(years) == 1 else None
        text = inside
    m = _COMPACT.fullmatch(text)
    if m:
        return _valid_year(int(m[1]), int(m[2]), int(m[3] or 1))
    if _TIME.fullmatch(text):
        try:
            year = datetime.fromisoformat(text.replace("Z", "+00:00")).year
        except ValueError:
            return None
        return year if 1996 <= year <= 2001 else None
    m = _NUMERIC.fullmatch(text)
    if m:
        first, middle, last = m[1], m[3], m[4]
        if len(first) == 4 and len(middle) <= 2 and len(last or "") <= 2:
            return _valid_year(int(first), int(middle), int(last or 1))
        if len(first) <= 2 and len(middle) == 4 and last is None:
            return _valid_year(int(middle), int(first), 1)
        if len(first) <= 2 and len(middle) <= 2 and len(last or "") == 4:
            # American and European forms imply the same year.
            a, b, year = int(first), int(middle), int(last)
            return _valid_year(year, a, b) or _valid_year(year, b, a)
        return None
    # Keep year-only book imprints, named months and unknown month/day markers.
    # A second numeral must never be discarded as a harmless suffix.
    match = _CORE.search(text)
    if not match:
        return None
    if not re.search(r"\d", text[:match.start()] + text[match.end():]):
        return int(match[1])
    for fmt in ("%B %d %Y", "%b %d %Y", "%d %B %Y", "%d %b %Y",
                "%Y %B %d", "%Y %b %d"):
        try:
            return datetime.strptime(text.replace(",", ""), fmt).year
        except ValueError:
            continue
    return None


def _valid_year(year, month, day):
    if 1996 <= year <= 2001:
        try:
            return date(year, month, day).year
        except ValueError:
            pass
    return None


def date_warnings(edition, year, title="", volume=""):
    """Conservative review hints only. Do not replace metadata.date with edition numbers."""
    reasons = []
    for value, label in ((edition, "identifier"), (title, "title"), (volume, "volume")):
        years = set(_ID_YEAR.findall(str(value)))
        if not years:
            continue
        if str(year) not in years:
            reasons.append("publication_" + label + "_differs_from_metadata_date")
        elif any(int(y) > 2001 for y in years):
            reasons.append("publication_" + label + "_spans_later_years")
    return reasons


def partial_date_precision(raw):
    """An explicit publication year can survive zero-filled lower fields, never a range."""
    m = re.fullmatch(r"(199[6-9]|200[01])-(00|0[1-9]|1[0-2])-00", str(raw).strip())
    if m:
        return 'year' if m[2] == '00' else 'month'
    return None


def publication_year(raw):
    if partial_date_precision(raw):
        return int(str(raw).strip()[:4])
    return issue_year(raw)


def metadata_date_hint(raw):
    precision = partial_date_precision(raw)
    if not precision:
        return {}
    return {'date_precision': precision, 'year_evidence_for_target': False,
            'year_basis': 'Explicit publication year from metadata.date. Zero components are unknown.',
            'date_missing_parts': True}
