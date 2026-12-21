"""Match a raw publication stamp to its witnessed IA search date, never to a cited site."""
from __future__ import annotations

import re
from datetime import date


_MONTHS = {}
for _number, _month in enumerate(("january", "february", "march", "april", "may", "june",
                                  "july", "august", "september", "october", "november", "december"), 1):
    _MONTHS[_month] = _MONTHS[_month[:3]] = _number
_MONTHS["sept"] = 9
_SEARCH = re.compile(r"([0-9]{4}-[0-9]{2}-[0-9]{2})(?:T00:00:00(?:[.]0+)?Z)?")
_MIDNIGHT = re.compile(r"(?:T00:00:00(?:[.]0+)?Z| 00:00:00(?:[.]0+)?)$")
_YEAR_FIRST = re.compile(r"([0-9]{4})([-/ ])([0-9]{1,2})(?:\2([0-9]{1,2}))?")
_YEAR_LAST = re.compile(r"([0-9]{1,2})([-/])([0-9]{1,2})\2([0-9]{2}|[0-9]{4})")
_DAY_MONTH = re.compile(r"([0-9]{1,2})[- ]([a-z]{3,9})\.?[- ]([0-9]{4})", re.ASCII | re.I)
_MONTH_DAY = re.compile(r"([a-z]{3,9})\.? (?:([0-9]{1,2}),? )?([0-9]{4})", re.ASCII | re.I)


def match(edition, stamp):
    """Return the deterministic rule and original precision, or None on a conflict.

    In particular the century and order of a short numeric date must be
    witnessed by the same item, not guessed from locale or today's year.
    """
    catalog, year = edition.get("date"), edition.get("year")
    if (type(year) is not int or not 1996 <= year <= 2001 or not isinstance(catalog, str)
            or not isinstance(stamp, str) or len(stamp) > 128 or not stamp.isascii()):
        return
    search = _SEARCH.fullmatch(catalog)
    if not search:
        return
    try:
        day = date.fromisoformat(search[1])
    except ValueError:
        return
    if day.year != year:
        return
    value = _MIDNIGHT.sub("", stamp.strip())
    if value == str(year) and (day.month, day.day) == (1, 1):
        return "year", "year"
    if value == day.strftime("%Y%m%d"):
        return "compact-day", "day"
    if raw := _YEAR_FIRST.fullmatch(value):
        if int(raw[1]) != year:
            return
        month, number = int(raw[3]), int(raw[4] or 0)
        if raw[4] and number:
            if (day.month, day.day) == (month, number):
                return "year-first-day", "day"
        elif raw[3] == "00" and raw[4] == "00" and (day.month, day.day) == (1, 1):
            return "zero-month-day", "year"
        elif 1 <= month <= 12 and raw[4] in (None, "00") and day.day == 1:
            if day.month == month:
                return "month", "month"
            if day.month == 1 and raw[4] == "00":
                # IA indexes some YYYY-MM-00 dates at Jan 1 of the same year.
                # Keep the literal month and an unknown day in the proof.
                return "zero-day-year-index", "month"
        return
    if raw := _YEAR_LAST.fullmatch(value):
        if raw[4] not in (str(year), str(year)[-2:]):
            return
        pair = int(raw[1]), int(raw[3])
        if pair in ((day.month, day.day), (day.day, day.month)):
            return ("short-year-day" if len(raw[4]) == 2 else "year-last-day"), "day"
        return
    if raw := _DAY_MONTH.fullmatch(value):
        if (int(raw[1]), _MONTHS.get(raw[2].lower()), int(raw[3])) == (day.day, day.month, day.year):
            return "named-month-day", "day"
    if raw := _MONTH_DAY.fullmatch(value):
        if (_MONTHS.get(raw[1].lower()), int(raw[2] or 1), int(raw[3])) == (day.month, day.day, day.year):
            return ("named-month-day", "day") if raw[2] else ("named-month", "month")
