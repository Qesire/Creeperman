"""Find independent directories in a verified index, without granting a request."""
import re
from urllib.parse import urlsplit

from . import directory_growth as growth
from . import resource_archives
from .dated_archive import _ArchivePage
from .web_columns import _href

_HOST = re.compile(rb'https?://([a-zA-Z0-9.-]{3,253})(?:/[a-zA-Z0-9._~/-]{0,509})?(?=["\'\s>])')
_SIMPLE = re.compile(rb'["\']?\s*>([^<&]*)</[aA]\s*>')
_RAW = re.compile(r"""\shref\s*=\s*(?:"([^"]*)"|'([^']*)'|([^\s>]*))""", re.I)
_SKIP = re.compile(r"\b(?:subscribe|unsubscribe|manage (?:my |existing )?subscription|"
                   r"issue tracker|report (?:an issue|a bug)|advertise|promotions?|sponsored)\b", re.I)
_TRACKER = re.compile(r"/(?:issues?|bugs?|tracker|tickets?|ads?|sponsors?|click|redirect)(?:/|$)", re.I)
_NEWS = re.compile(r"/(?:newsletters?|backissues|bulletins?|webguide|directories)(?:/|\.html?|/index\.html?)?$", re.I)


class _Index(_ArchivePage):
    ambiguous = False
    refresh = None

    def handle_starttag(self, tag, attrs):
        fields = dict(attrs)
        if tag == "base":
            self.ambiguous = True
            self.refresh = ""
        elif tag == "meta" and any(k == "http-equiv" and (v or "").strip().lower() == "refresh"
                                   for k, v in attrs):
            self.ambiguous = True
            content = fields.get("content") or ""
            self.refresh = (content if self.refresh is None and len(fields) == len(attrs)
                            and content in self.get_starttag_text() else "")
        if (tag in ("form", "iframe", "object", "textarea", "select", "button", "math")
                or "onclick" in fields or "inert" in fields or (fields.get("aria-hidden") or "").lower() == "true"
                or tag == "a" and ("download" in fields or not self.literal(fields.get("href")))):
            attrs = [*attrs, ("hidden", "")]
        super().handle_starttag(tag, attrs)

    def literal(self, href):
        # HTMLParser decodes character references even inside attributes.
        # Require the exact raw href rather than a synthesized equivalent.
        if not href:
            return False
        matches = _RAW.findall(self.get_starttag_text())
        return len(matches) == 1 and href in matches[0]


def _signal(url, label, specialists):
    if not label or _SKIP.search(label):
        return None
    if url in specialists:
        return "specialist"
    path = urlsplit(url).path
    if _TRACKER.search(path):
        return None
    kind = growth.signal(url, label)
    if kind == "archive":
        # Some list owners print the full archive address as the only
        # visible label. Require agreement before trusting that signal.
        if resource_archives.calendar(url) and growth.public(label) == url:
            return "list-archive"
        # A bare /issues or /news can belong to almost any project. Prefer
        # an editorial label or a directory whose purpose is explicit.
        return growth.signal("/", label) or ("archive" if _NEWS.search(path) else None)
    return kind


def _possible(body, eligible, specialists):
    for match in _HOST.finditer(body):
        if not eligible(match[1].decode("ascii").lower()):
            continue
        # Skip DOCTYPEs, namespace URLs and image sources. An unusually
        # long whitespace run falls through to the full parser.
        before = body[max(0, match.start()-48):match.start()].rstrip(b"'\"").rstrip()
        field = before[:-1].rstrip()
        if before and not before.endswith(b"=") or len(field) >= 4 and field[-4:].lower() != b"href":
            continue
        # Check plain labels cheaply. Nested markup or entities require
        # the full parser. No match from this pass is ever a witness.
        simple = _SIMPLE.match(body, match.end())
        if simple is None:
            return True
        url = growth.public(match[0].decode("ascii"))
        label = " ".join(simple[1].decode("utf-8", "replace").split())
        if url and _signal(url, label, specialists):
            return True
    return False


def leads(index, body, hosts, specialists):
    """Return only authorized cross-provider leads, keyed by canonical HTTPS URL."""
    if not hosts:
        return {}
    return _scan(index, body, hosts, specialists, hosts, review=False)[0]


def partition(index, body, hosts, specialists, *, owners=None):
    """Separate routes from review-only witnesses in one pass over a paid index.

    hosts is the enabled exact-host map. owners, when supplied, is the full
    policy map, including disabled services and aliases of the publisher.
    A witness has no destination provider and cannot be used as a route.
    """
    return _scan(index, body, hosts, specialists, hosts if owners is None else owners, review=True)


def _landing(index, page, target):
    """A printed default document on a paid directory stub, never a redirect grant."""
    match = re.fullmatch(r"\s*[0-9]+\s*;\s*url\s*=\s*(\S+)\s*", page.refresh or "", re.I)
    if not match or match[1] != target or growth.public(target) != target:
        return {}
    end = 0
    for link in page.find("a"):
        nested = link.start < end
        end = max(end, link.end)
        if not nested and _href(page, link) == target and page.text(link) == target:
            witness = dict(activation="directory_alias", url=target, href=target, parent=index.url,
                           provider=index.provider, index=index.key, index_sha256=page.sha256,
                           position=list(link.pos), signal="index", label=target)
            return {target: (index.provider, witness)}
    return {}


def _scan(index, body, hosts, specialists, owners, *, review):
    routes, prospects = {}, {}
    if not isinstance(body, bytes) or b"http" not in body:
        return routes, prospects
    try:
        parent = urlsplit(index.url).hostname
        if not parent:
            return routes, prospects
        target = index.url+"index.html"
        landing = (review and index.key.startswith("learned-") and index.url.endswith("/")
                   and hosts.get(parent) == owners.get(parent) == index.provider
                   and target.encode() in body)
        parent = parent.removeprefix("www.")

        def eligible(host):
            return ((review or host in hosts) and host.removeprefix("www.") != parent
                    and owners.get(host) != index.provider and hosts.get(host) != index.provider)

        # Most calendars have thousands of relative links but no eligible
        # external host. Avoid constructing an HTML tree for those pages.
        if not landing and not _possible(body, eligible, specialists):
            return routes, prospects
        page = _Index(body)
        if page.ambiguous:
            return _landing(index, page, target) if landing else routes, prospects
    except (UnicodeError, ValueError, AssertionError):
        return routes, prospects
    end = 0
    for link in page.find("a"):
        nested = link.start < end
        end = max(end, link.end)
        if nested:
            continue
        href = _href(page, link)
        url = growth.public(href)
        if not url or url in routes or url in prospects or not eligible(host := urlsplit(url).hostname):
            continue
        label = page.text(link)
        if len(label) > 160 or not (kind := _signal(url, label, specialists)):
            continue
        witness = dict(activation="index_link", url=url, href=href, parent=index.url, provider=index.provider,
                       index=index.key, index_sha256=page.sha256, position=list(link.pos), signal=kind, label=label)
        if host in hosts and hosts[host] == owners.get(host):
            routes[url] = hosts[host], witness
        elif review:
            prospects[url] = witness
    return routes, prospects
