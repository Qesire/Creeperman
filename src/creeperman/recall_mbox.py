"""Bounded, memory-only extraction of historical public Pipermail hostname mentions."""
from collections import Counter
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from functools import lru_cache
from pathlib import Path
from urllib.request import build_opener, HTTPRedirectHandler, Request
from urllib.error import HTTPError
import gzip
import hashlib
import io
import re
import time
from creeperman.recall_crosscheck import url_at

ARCHIVES = ("https://sourceware.org/pipermail/cygwin/", "https://gcc.gnu.org/pipermail/gcc/",
            "https://lists.isc.org/pipermail/bind-users/", "https://lists.osgeo.org/pipermail/grass-user/")
ARCHIVES += (
    "https://gcc.gnu.org/pipermail/gcc-bugs/",
    "https://gcc.gnu.org/pipermail/gcc-help/",
    "https://gcc.gnu.org/pipermail/gcc-patches/",
    "https://lists.isc.org/pipermail/bind-workers/",
    "https://lists.isc.org/pipermail/inn-bugs/",
    "https://lists.isc.org/pipermail/inn-workers/",
    "https://lists.osgeo.org/pipermail/grass-dev/",
    "https://lists.osgeo.org/pipermail/mapserver-users/",
    "https://lists.osgeo.org/pipermail/proj/",
    "https://lists.rtems.org/pipermail/users/",
    "https://sourceware.org/pipermail/binutils/",
    "https://sourceware.org/pipermail/gdb/",
    "https://sourceware.org/pipermail/libc-alpha/",
    "https://www.tuhs.org/pipermail/tuhs/",
)
ARCHIVES += (
    "https://gcc.gnu.org/pipermail/gcc-cvs/",
    "https://gcc.gnu.org/pipermail/gcc-testresults/",
    "https://gcc.gnu.org/pipermail/java/",
    "https://gcc.gnu.org/pipermail/libstdc++/",
    "https://lists.balabit.hu/pipermail/syslog-ng/",
    "https://lists.gnupg.org/pipermail/gcrypt-devel/",
    "https://lists.gnupg.org/pipermail/gnupg-devel/",
    "https://lists.gnupg.org/pipermail/gnupg-users/",
    "https://lists.isc.org/pipermail/bind-announce/",
    "https://lists.mplayerhq.hu/pipermail/mplayer-cvslog/",
    "https://lists.mplayerhq.hu/pipermail/mplayer-dev-eng/",
    "https://lists.mplayerhq.hu/pipermail/mplayer-users/",
    "https://sourceware.org/pipermail/crossgcc/",
    "https://sourceware.org/pipermail/cygwin-apps/",
    "https://sourceware.org/pipermail/ecos-discuss/",
    "https://sourceware.org/pipermail/gdb-patches/",
    "https://sourceware.org/pipermail/libc-hacker/",
)
PLAIN = (
    "https://mail.python.org/pipermail/edu-sig/",
    "https://mail.python.org/pipermail/mailman-developers/",
    "https://mail.python.org/pipermail/mailman-users/",
    "https://mail.python.org/pipermail/xml-sig/",
)
PLAIN += (
    "https://mail.python.org/pipermail/python-list/",
    "https://mail.python.org/pipermail/tutor/",
    "https://mail.python.org/pipermail/python-dev/",
    "https://mail.python.org/pipermail/python-announce-list/",
    "https://mail.python.org/pipermail/db-sig/",
    "https://mail.python.org/pipermail/distutils-sig/",
    "https://mail.python.org/pipermail/doc-sig/",
    "https://mail.python.org/pipermail/image-sig/",
    "https://mail.python.org/pipermail/python-bugs-list/",
    "https://mail.python.org/pipermail/python-checkins/",
    "https://mail.python.org/pipermail/matrix-sig/",
    "https://mail.python.org/pipermail/idle-dev/",
    "https://mail.python.org/pipermail/pythonmac-sig/",
    "https://mail.python.org/pipermail/python-win32/",
    "https://mail.python.org/pipermail/cplusplus-sig/",
    "https://mail.python.org/pipermail/meta-sig/",
    "https://mail.python.org/pipermail/expat-discuss/",
    "https://mail.python.org/pipermail/catalog-sig/",
    "https://mail.python.org/pipermail/i18n-sig/",
    "https://mail.python.org/pipermail/mailman-i18n/",
    "https://mail.python.org/pipermail/python-crypto/",
    "https://mail.python.org/pipermail/python-uk/",
    "https://mail.python.org/pipermail/mailman-announce/",
    "https://mail.python.org/pipermail/compiler-sig/",
    "https://mail.python.org/pipermail/import-sig/",
    "https://mail.python.org/pipermail/types-sig/",
    "https://mail.python.org/pipermail/scipy-user/",
    "https://mail.python.org/pipermail/numpy-discussion/",
    "https://mail.python.org/pipermail/scipy-dev/",
    "https://mail.python.org/pipermail/patches/",
    "https://mail.python.org/pipermail/expat-checkins/",
)
ARCHIVES += (
    "https://lists.isc.org/pipermail/inn-patches/",
    "https://lists.isc.org/pipermail/inn-committers/",
    "https://lists.isc.org/pipermail/dhcp-announce/",
    "https://lists.isc.org/pipermail/dhcp-hackers/",
)
ARCHIVES += (
    "https://lists.linux.it/pipermail/flug/",
    "https://lists.linux.it/pipermail/glug/",
    "https://lists.linux.it/pipermail/primipassi/",
    "https://lists.linux.it/pipermail/tp/",
    "https://lists.linux.org.au/pipermail/linux-aus/",
    "https://lists.mplayerhq.hu/pipermail/mplayer-felhasznalok/",
    "https://lists.nclug.org/pipermail/nclug/",
    "https://lists.ozlabs.org/pipermail/linuxppc-dev/",
    "https://lists.ozlabs.org/pipermail/linuxppc-embedded/",
    "https://lists.plug.org.au/pipermail/plug/",
    "https://mail.kde.org/pipermail/kde/",
    "https://mailman.videolan.org/pipermail/vlc-devel/",
    "https://mailman.videolan.org/pipermail/vlc/",
)
WEEKLY = (
    "https://lists.horde.org/archives/dev/",
    "https://lists.horde.org/archives/horde/",
    "https://lists.horde.org/archives/imp/",
)
GNU = (
    "https://lists.gnu.org/archive/mbox/automake/",
    "https://lists.gnu.org/archive/mbox/bug-autoconf/",
    "https://lists.gnu.org/archive/mbox/bug-automake/",
    "https://lists.gnu.org/archive/mbox/bug-bash/",
    "https://lists.gnu.org/archive/mbox/bug-fileutils/",
    "https://lists.gnu.org/archive/mbox/bug-gnu-emacs/",
    "https://lists.gnu.org/archive/mbox/bug-gnu-utils/",
    "https://lists.gnu.org/archive/mbox/bug-groff/",
    "https://lists.gnu.org/archive/mbox/bug-grub/",
    "https://lists.gnu.org/archive/mbox/bug-hurd/",
    "https://lists.gnu.org/archive/mbox/bug-make/",
    "https://lists.gnu.org/archive/mbox/bug-sh-utils/",
    "https://lists.gnu.org/archive/mbox/bug-textutils/",
    "https://lists.gnu.org/archive/mbox/emacs-devel/",
    "https://lists.gnu.org/archive/mbox/gcl-devel/",
    "https://lists.gnu.org/archive/mbox/gnu-misc-discuss/",
    "https://lists.gnu.org/archive/mbox/groff/",
    "https://lists.gnu.org/archive/mbox/guile-devel/",
    "https://lists.gnu.org/archive/mbox/guile-user/",
    "https://lists.gnu.org/archive/mbox/help-emacs-windows/",
    "https://lists.gnu.org/archive/mbox/help-gnu-emacs/",
    "https://lists.gnu.org/archive/mbox/help-hurd/",
    "https://lists.gnu.org/archive/mbox/help-make/",
    "https://lists.gnu.org/archive/mbox/hurd-devel/",
    "https://lists.gnu.org/archive/mbox/info-gnu-emacs/",
    "https://lists.gnu.org/archive/mbox/info-gnu/",
    "https://lists.nongnu.org/archive/mbox/bug-cvs/",
    "https://lists.nongnu.org/archive/mbox/info-cvs/",
    "https://lists.nongnu.org/archive/mbox/lynx-dev/",
)
IETF = "https://www.ietf.org/ietf-ftp/ietf-mail-archive/ietf/"
IETF_COLLECTION = re.compile(r"https://www\.ietf\.org/ietf-ftp/ietf-mail-archive/[a-z0-9-]+/")
RECEIVED_ENVELOPE = re.compile(rb"(?mi)(?:\A|\n)(\r?\n)(?=Received:[ \t])")
MESSAGE_ID = re.compile(rb"(?mi)^Message-ID:[ \t]*[^\r\n]+")
MONTHS = ("January February March April May June July August September October November December").split()
MAX_ARCHIVE, MAX_CONTENT = 12 * 2**20, 48 * 2**20
DOMAIN = re.compile(rb"(?i)(?<![a-z0-9_.-])(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+"
                    rb"[a-z]{2,63}(?![a-z0-9_-])")
FROM = re.compile(rb"(?mi)^From:[^\r\n]*")
DATE = re.compile(rb"(?mi)^Date:[ \t]*([^\r\n]+)")
BREAK = re.compile(rb"\r?\n\r?\n")
ENVELOPE = re.compile(rb"(?m)^From [^\r\n]{1,320}? ((?:Mon|Tue|Wed|Thu|Fri|Sat|Sun)"
                      rb" [A-Za-z]{3} +\d{1,2} \d\d:\d\d:\d\d(?: [A-Z+-][A-Za-z0-9:+-]*)?"
                      rb" \d{4})[^\r\n]*\r?\n")
MAIL = re.compile(rb"(?i)(?:@|[ \t]+at[ \t]+)$")
WEB = re.compile(rb"(?i)(?:https?|ftp)://$")
LOCAL = re.compile(rb"(?i)(?:[^\s<>/]*@|[ \t]+at[ \t]+|[.][a-z0-9_])")
RANK = {"url_hostname": 5, "literal_www": 4, "sender_domain": 3,
        "address_domain": 2, "literal_domain": 1}


@lru_cache(maxsize=1)
def _default_tlds():
    p = Path(__file__).resolve().parents[2] / "config" / "iana_tlds_2026-12-02.txt"
    return frozenset(s.lower() for s in p.read_bytes().splitlines() if s and not s.startswith(b"#"))


SYSLOG_ENVELOPE = re.compile(rb"(?m)^From [^\r\n]{1,240}? +(\d{1,2} [A-Za-z]{3} (?:19\d\d|20\d\d)"
                             rb" \d\d:\d\d:\d\d)[^\r\n]{0,48}\r?\n")
MMDF = re.compile(rb"(?m)^(\x01{4})\r?\n(?=[a-zA-Z0-9-]+:)")


def _week_start(base, name):
    match = re.fullmatch(r"Week-of-Mon-((?:199[6-9]|200[01])\d{4})\.txt\.gz", name)
    if not match:
        raise ValueError("unsupported weekly archive URL")
    start = datetime.strptime(match[1], "%Y%m%d").date()
    # The dev index contains one Tuesday-labelled file. No inferred sibling URLs.
    if start.weekday() != 0 and base + name != (
            "https://lists.horde.org/archives/dev/Week-of-Mon-20001024.txt.gz"):
        raise ValueError("weekly archive does not start on Monday")
    return start


def _source(url):
    root, _, name = url.rpartition("/")
    base = root + "/"
    if base in WEEKLY:
        start = _week_start(base, name)
        return root.rsplit("/", 1)[1], start.year, start.month
    if base in GNU:
        match = re.fullmatch(r"(199[6-9]|200[01])-(0[1-9]|1[012])", name)
        if not match:
            raise ValueError("unsupported GNU monthly archive URL")
        return root.rsplit("/", 1)[1], int(match[1]), int(match[2])
    if IETF_COLLECTION.fullmatch(base):
        match = re.fullmatch(r"(199[6-9]|200[01])-(0[1-9]|1[012])(?:\.mail)?", name)
        if not match:
            raise ValueError("unsupported IETF monthly archive URL")
        return "ietf", int(match[1]), int(match[2])
    suffix = r"\.txt" if base in PLAIN else r"\.txt\.gz"
    m = re.fullmatch(r"(199[6-9]|200[01])-([A-Za-z]+)" + suffix, name)
    if base not in ARCHIVES + PLAIN or not m or m[2] not in MONTHS:
        raise ValueError("unsupported public monthly archive URL")
    return root.rsplit("/", 1)[1], int(m[1]), MONTHS.index(m[2]) + 1


def _date(raw):
    try:
        return parsedate_to_datetime(raw.decode("ascii"))
    except (ValueError, TypeError, OverflowError, IndexError):
        return None


def download_limit(url):
    """An uncompressed mailbox is already the bounded decoded payload."""
    _source(url)
    root = url.rpartition("/")[0] + "/"
    return MAX_CONTENT if root in PLAIN + GNU or IETF_COLLECTION.fullmatch(root) else MAX_ARCHIVE


def extract_month(url, content, *, use_envelope=True, tlds=None, allow_mixed_ietf=False):
    """Strongest literal match per host and year. Offsets in the unmodified decoded archive."""
    family, year, month = _source(url)
    if not isinstance(content, bytes) or len(content) > download_limit(url):
        raise ValueError("expected bounded archive")
    base, _, name = url.rpartition("/")
    week = _week_start(base + "/", name) if base + "/" in WEEKLY else None
    plain = base + "/" in PLAIN + GNU or bool(IETF_COLLECTION.fullmatch(base + "/"))
    if plain:
        data = content
        if data.startswith(b"\x1f\x8b"):
            raise ValueError("unexpected compression")
    else:
        if not content.startswith(b"\x1f\x8b"):
            raise ValueError("expected bounded gzip")
        with gzip.GzipFile(fileobj=io.BytesIO(content)) as gz:
            data = gz.read(MAX_CONTENT + 1)
        if len(data) > MAX_CONTENT:
            raise ValueError("decompressed month too large")
    separator = ENVELOPE
    fmt = "mbox"
    if family == "syslog-ng":
        separator = SYSLOG_ENVELOPE
    elif family == "ietf" and data.startswith(b"\x01" * 4):
        fmt, separator = "mmdf", MMDF
    elif (family == "ietf" and IETF_COLLECTION.fullmatch(base + "/") and not ENVELOPE.search(data)
          and RECEIVED_ENVELOPE.search(data)):
        fmt, separator = "received", RECEIVED_ENVELOPE
    source_family = "public_ietf_" + fmt if family == "ietf" else "public_mbox_" + family
    location = "in plaintext" if plain else "after gzip"
    allowed = (_default_tlds() if tlds is None else
               {t.lower().encode("ascii") if isinstance(t, str) else t.lower() for t in tlds})
    digest = hashlib.sha256(content).hexdigest()
    envs = list(separator.finditer(data))
    if data.strip() and not envs:
        raise ValueError("unrecognized mailbox format")
    stats, records = Counter(), {}
    for num, env in enumerate(envs, 1):
        lo = env.end()
        hi = envs[num].start() if num < len(envs) else len(data)
        sep = BREAK.search(data, lo, hi)
        field = DATE.search(data, lo, sep.start()) if sep else None
        dt = _date(field[1]) if field else None
        if not dt:
            stats["missing_or_bad_date"] += 1
            continue
        flags = []
        if fmt == "received":
            if not (FROM.search(data,lo,sep.start()) and MESSAGE_ID.search(data,lo,sep.start())):
                stats["incomplete_received_header"] += 1
                continue
            if dt.year != year:
                stats["date_not_archive_year"] += 1
                continue
            flags.append("received_header_block")
        header_value = dt.isoformat()
        header_year, pos = dt.year, field.start(1)
        semantics = "Message Date header year matches archive year. Mention only."
        record_year = year
        if week is not None:
            # Weekly archives can span two different calendar years.
            if not 1996 <= dt.year <= 2001 or not 0 <= (dt.date() - week).days < 7:
                stats["outside_archive_week_or_period"] += 1
                continue
            record_year = dt.year
            flags.append("weekly_archive")
            semantics = "Message Date header within seven days starting on the archive label date."
            stats["weekly_headers"] += 1
        elif (family == "syslog-ng" and dt.year != year and 1996 <= dt.year <= 2001
                and dt.tzinfo is not None and dt.astimezone(timezone.utc).strftime("%Y-%m")
                == f"{year:04d}-{month:02d}"):
            # Keep the year printed in the header. The archive groups the same instant by UTC.
            record_year = dt.year
            flags.append("utc_month_boundary")
            semantics = "Message header local year. UTC date matches the archive month."
            stats["utc_month_boundary"] += 1
        elif allow_mixed_ietf and family == "ietf" and dt.year != year and 1996 <= dt.year <= 2001:
            record_year = dt.year
            flags.append("message_year_differs_from_container")
            semantics = "Message Date header in a mixed-year IETF container. Container label kept separately."
            stats["mixed_year_header"] += 1
        elif dt.year != year:
            stats["date_not_archive_year"] += 1
            # Restrict the measured migration exception to its own list.
            known_migration = (family == "grass-user" and dt.year == 2007) or (
                family == "grass-dev" and dt.date().isoformat() == "2007-11-14") or (
                  family == "gnupg-devel" and dt.date().isoformat() == "2003-10-07")
            if not (use_envelope and known_migration):
                continue
            dt = _date(env[1])
            if not dt or (dt.year, dt.month) != (year, month):
                continue
            pos = env.start(1)
            flags.append("date_header_disagrees")
            semantics = (f"Mbox From_ envelope agrees with archive month. Date header states "
                             f"{header_year}. Mention only.")
            stats["mbox_envelope_year"] += 1
        elif dt.month != month:
            flags.append("header_month_differs")
            stats["header_month_differs"] += 1
        stats["dated_messages"] += 1
        sender = FROM.search(data, lo, sep.start())
        regions = [(sender.start(), sender.end(), True)] if sender else []
        regions.append((sep.end(), hi, False))
        for start, end, in_header in regions:
            for match in DOMAIN.finditer(data, start, end):
                raw, name = match[0], match[0].lower()
                a, b = match.span()
                if (len(name) > 253 or name.rsplit(b".", 1)[1] not in allowed
                        or name.endswith(b".arpa") or LOCAL.match(data, b, min(end, b + 320))):
                    continue
                prefix = data[max(start, a - 32):a]
                if MAIL.search(prefix):
                    role = "sender_domain" if in_header else "address_domain"
                elif in_header:
                    continue
                elif WEB.search(prefix):
                    role = "url_hostname"
                elif name.startswith(b"www."):
                    role = "literal_www"
                else:
                    role = "literal_domain"
                stats[role] += 1
                rank = RANK[role]
                identity = (record_year, name)
                addr = ''
                if role == "url_hostname":
                    url_offset = a - len(WEB.search(prefix)[0])
                    addr = url_at(data, url_offset, name.decode("ascii"))
                    if addr and (url_offset + len(addr) > end or "/~" in addr):
                        addr = ''
                previous = records.get(identity)
                if previous and (rank, bool(addr)) <= (previous["rank"], bool(previous.get("literal_url"))):
                    continue
                records[identity] = dict(
                    hostname=name.decode("ascii"), raw_hostname=raw.decode("ascii"),
                    source_url=url, sha256=digest, year=record_year, date=dt.isoformat(),
                    locator=f"{fmt} {num}; date byte {pos}; hostname bytes [{a},{b}) {location}",
                    byte_offset=a, byte_end=b, date_offset=pos, message_number=num,
                    role=role, rank=rank, source_family=source_family,
                    date_semantics=semantics, header_year=header_year, flags=list(flags),
                    evidence="historical_message_mention", year_evidence_for_target=False)
                if addr:
                    records[identity].update(literal_url=addr, url_offset=url_offset)
                    context = b' '.join(data[max(start,url_offset-96):min(end,b+96)].lower().split())
                    if len(context) >= len(name) + 64:
                        records[identity]["context_sha256"] = hashlib.sha256(context).hexdigest()
                if fmt == "received":
                    records[identity]['locator'] = records[identity]['locator'].replace('received ', 'received-header ', 1)
                if week is not None:
                    records[identity].update(archive_week=week.isoformat())
                if record_year != year:
                    records[identity].update(archive_year=year)
                if family in {"grass-dev", "gnupg-devel"} and "date_header_disagrees" in flags:
                    # Historical monthly envelope is reproducible. It can be a bulk import timestamp.
                    records[identity].update(field_date=f"{year:04d}-{month:02d}",
                                        date_precision="archive_month", header_date=header_value,
                                        header_offset=field.start(1))
    for row in records.values():
        if data[row["byte_offset"]:row["byte_end"]] != row["raw_hostname"].encode("ascii"):
            raise ValueError("hostname byte range does not match")
        if "literal_url" in row and not data.startswith(row["literal_url"].encode("ascii"), row["url_offset"]):
            raise ValueError("URL byte range does not match")
    return dict(source_url=url, sha256=digest, bytes=len(content), decompressed_bytes=len(data),
                compression="none" if plain else "gzip", format=fmt,
                messages=len(envs), stats=dict(stats), unique=len(records),
                verified_ranges=len(records), records=list(records.values()))


def action(status):
    """Stop the provider on a throttle or refusal, never retry it inline."""
    if status == 200:
        return "accept"
    if status in (403, 429, 503):
        return "pause"
    return "retry" if status in (0, 408, 425, 500, 502, 504) else "skip"


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def _fetch(url):
    req = Request(url, headers={"Accept-Encoding": "identity",
                                "User-Agent": "Creeperman-Historical-Web-Research/1.0"})
    try:
        with build_opener(_NoRedirect()).open(req, timeout=12) as response:
            return response.status, response.read(download_limit(url) + 1)
    except HTTPError as exc:
        exc.close()
        return exc.code, b""


def get(url, use_envelope=True, *, fetch=None, attempts=2, sleep=time.sleep, tlds=None, allow_mixed_ietf=False):
    """Return (batch, status) for the collector. Pause this provider when action(status) is pause."""
    _source(url)
    if not 1 <= attempts <= 5:
        raise ValueError("invalid retry budget")
    for attempt in range(attempts):
        try:
            status, data = (fetch or _fetch)(url)
        except HTTPError as exc:
            exc.close()
            status = exc.code
        except OSError:
            status = 0
        if status == 200:
            return extract_month(url, data, use_envelope=use_envelope, tlds=tlds,
                                 allow_mixed_ietf=allow_mixed_ietf), status
        if action(status) != "retry" or attempt + 1 >= attempts:
            return None, status
        sleep(2 ** attempt)
