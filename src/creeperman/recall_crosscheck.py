"""Same-year, exact-host attribution. No inferred variants, years or extra credits."""
from __future__ import annotations

from hashlib import sha256
import re
from urllib.parse import urlsplit
from .recall_file_filter import VERSION as FILE_RULE, file_reason

_LITERAL = re.compile(rb"""(?i)https?://[!-~]{1,1024}""")
_STOP = re.compile(rb"""[<>"']""")
_HASH = re.compile(r"[0-9a-fA-F]{64}")


def observed_url(url, host):
    """Return an actual HTTP(S) string only. Do not manufacture a scheme or path."""
    if not isinstance(url, str) or not url or len(url) > 1032 or any(
            x in url for x in ('@', '?', '#', '\\', '<', '>', '"', "'")):
        return ''
    if re.search(r'[\s\x00-\x1f\x7f]', url):
        return ''
    try:
        p = urlsplit(url)
        if (p.scheme not in ('http', 'https') or p.hostname != host.lower() or
                p.username is not None or p.netloc.endswith(':') or p.port == 0):
            return ''
    except ValueError:
        return ''
    return url


def url_at(body, pos, host):
    """Extract only a verbatim, delimited URL. Keep incomplete OCR tokens as hints."""
    m = _LITERAL.match(body, pos)
    if not m or (pos >= 3 and body[pos-3:pos] == b'://'):
        return ''
    raw = _STOP.split(m[0], 1)[0]
    end = pos + len(raw)
    if end < len(body) and body[end] not in b" \r\n\t<>\"'":
        return ''
    if raw.endswith((b',', b';', b')', b'.', b']', b'}', b'!')):
        return ''
    return observed_url(raw.decode('ascii'), host)


def issue_rows(body, meta, known, in_baseline, explicit, broad, labels, host_rx):
    """Best mention per issue. Retain other issues without charging their key again."""
    best = {}
    for web, rx in ((True, explicit), (False, broad)):
        for m in rx.finditer(body):
            token = m[1] if web else m[0]
            if not web and token.rsplit(b'.', 1)[-1].lower() not in labels:
                continue
            host = token.decode('ascii').lower()
            if not host_rx.fullmatch(host):
                continue
            # Neither userinfo nor a fragment before '_' identifies a hostname.
            end = m.end(1 if web else 0)
            if body[end:end+1] in (b'@', b'_'):
                continue
            pos = m.start()
            mail = pos > 0 and body[pos-1:pos] == b'@'
            url = url_at(body, pos, host) if web else ''
            rank = 5 if url else 4 if web and b'://' in m[0] else 3 if web else 1 if mail else 2
            if host in best and rank <= best[host][0]:
                continue
            best[host] = (rank, pos, m[0], url)
    for host, (rank, pos, token, url) in best.items():
        key = meta['year'], host
        support = key in known
        if not support:
            if in_baseline(*key):
                continue
            known.add(key)
        web = rank >= 3
        role = 'literal_web_address' if web else 'address_domain_only' if rank == 1 else 'literal_name'
        row = dict(meta, hostname=host, raw_token=token.decode('ascii'), byte_offset=pos,
                   source_family='periodical_ocr_web' if web else 'magazine_ocr_hostname',
                   evidence='dated_ocr_reference' if web else 'dated_text_hostname', role=role,
                   locator=meta['source_file'] + ':byte:' + str(pos))
        if support:
            row['support_only'] = True
        if url:
            row['literal_url'] = url
        context = b' '.join(body[max(0, pos-96):pos+len(token)+96].lower().split())
        if len(context) >= len(token) + 64:
            row['context_sha256'] = sha256(context).hexdigest()
        yield row



_MED_FIELDS = frozenset(('europe pmc med publication abstract',
                         'europe pmc med periodical title',
                         'europe pmc med periodical affiliation'))


def source_kind(family):
    f = family.lower()
    if f == 'linuxfocus english issue' or f in _MED_FIELDS:
        return 'publication'
    if f == 'w3c official css archive':
        return 'directory'
    if f == 'red hat linux powertools':
        return 'software'
    if f == 'wikipedia_usemod_2001':
        return 'wiki_revision'
    if f == 'debian webwml historical website and directories':
        return 'directory'
    if f in ('openbsd official events archive', 'netbsd official events archive',
             'netbsd official news archive', 'netbsd official ports archive'):
        return 'project_news'
    if 'cdx' in f or f == 'original_archive_record':
        return 'capture'
    if 'mbox' in f or 'usenet' in f or 'mmdf' in f or f == 'public_ietf_received':
        return 'discussion'
    if any(v in f for v in ('magazine', 'periodical', '_ocr', 'print_ocr')):
        return 'publication'
    if any(v in f for v in ('icann', 'traficom', 'wipo', 'registry_opinions')):
        return 'registry'
    if f.startswith('rfc_'):
        return 'rfc'
    if f in ('sec_filing', 'edgar_corpus'):
        return 'filing'
    if f == 'drum':
        return 'graph'
    if f == 'loc_sept11':
        return 'collection_list'
    if any(v in f for v in ('ports', 'release', 'rpm', 'software', 'package', 'suse',
                             'pkgsrc', 'documentation', 'slackware', 'distribution', 'lsm',
                             'bookmarks', 'howto', 'consultants')):
        return 'software'
    if 'directory' in f:
        return 'directory'
    if 'original_material' in f:
        return 'preserved_page'
    return 'unknown'


def witness(r, family=None):
    """Build a compact receipt. Keep the archive URL separate from the target URL."""
    y, host = r.get('year'), r.get('hostname')
    if type(y) is not int or not 1996 <= y <= 2001 or not isinstance(host, str) or not host:
        return
    host = host.lower()
    sha = r.get('sha256') or r.get('source_sha256') or r.get('result_sha256')
    src = r.get('source_url') or r.get('source')
    loc = r.get('locator') or r.get('record_locator')
    if not (isinstance(sha, str) and _HASH.fullmatch(sha) and isinstance(src, str)
            and src.startswith(('http://', 'https://')) and loc):
        return
    fam = family or r.get('source_family') or r.get('group') or r.get('evidence_type') or 'other'
    role = r.get('role') or r.get('evidence') or ''
    raw = r.get('raw_token') or ''
    kind = source_kind(fam)
    gazette = re.search(r'(?i)(?:lg-issue|/issue)(\d+)(?:[/.]|$)', src)
    if gazette and ('linuxgazette.net/' in src or '/gazette/www_root/' in src):
        kind = 'publication'
    addr = observed_url(r.get('literal_url'), host)
    field = r.get('raw_field')
    field_url = observed_url(r.get('url'), host)
    if not addr and field_url and isinstance(field, str) and field_url in field:
        addr = field_url
    if not addr and (kind == 'capture' or r.get('evidence_type') or r.get('group')
                     or role in ('href', 'literal_http_url', 'publisher_designated_home_page',
                                 'primary-site', 'original-site', 'alternate-site')):
        addr = observed_url(r.get('original_url') or r.get('url'), host)
    prefix = observed_url(raw, host)
    if not addr and prefix and (urlsplit(prefix).path or role == 'literal_http_url'):
        addr = prefix
    out = dict(year=y, hostname=host, family=fam, kind=kind, role=role, url=addr,
               sha256=sha.lower(), source=src, locator=str(loc))
    objection = file_reason(r, host)
    if objection:
        out['file_exclusion_reason'] = objection
        out['file_rule'] = FILE_RULE
    if kind == 'wiki_revision':
        # The August conversion and the January backup can contain the
        # same UseMod edits. Preserve both positions as one editorial source.
        out['origin_issue'] = 'wikipedia-usemod-2001'
    # A title, abstract and affiliation can be returned on different query
    # pages. They still describe a single article, even if the page SHA differs.
    if fam.lower() in _MED_FIELDS and re.fullmatch(r'[0-9]+', str(r.get('pmid') or '')):
        out['origin_issue'] = 'med-pmid-' + str(r['pmid'])
    if gazette and kind == 'publication' and ('linuxgazette.net/' in src or '/gazette/www_root/' in src):
        out['origin_issue'] = 'linux-gazette-' + str(int(gazette[1]))
    edition = str(r.get('edition') or '').lower()
    if kind == 'publication':
        for alias, title in (('pc-mag-', 'PC Magazine'), ('computer-shopper-', 'Computer Shopper'),
                             ('macworld', 'Macworld'), ('macuser', 'MacUser'),
                             ('pc-computing-', 'PC Computing'), ('acornuser', 'Acorn User')):
            if edition.startswith(alias):
                out['publication_title'] = title
                break
    if not addr and prefix:
        out['http_prefix'] = prefix
    for field in ('series', 'edition', 'field_date', 'support_only', 'capture_status', 'relation',
                  'evidence_scope', 'url_offset', 'file_url', 'date_url', 'year_basis',
                  'capture_timestamp', 'capture_mime', 'year_evidence_for_target', 'flags'):
        if r.get(field) is not None:
            out[field] = r[field]
    for field in ('member_sha256', 'member_or_stream_sha256', 'message_sha256',
                  'message_id_hash', 'context_sha256'):
        value = r.get(field)
        if isinstance(value, str) and _HASH.fullmatch(value):
            out[field] = value.lower()
    return out


def file_witness(row):
    """Re-evaluate old soft labels without treating any suffix as file proof."""
    host = row['hostname']
    if observed_url(row.get('url'), host):
        return ''
    # Older compact receipts omit member and raw path. Their old role and
    # flag decisions cannot be reused. Preserve a recorded exact path match.
    reason = row.get('file_exclusion_reason')
    if reason and (row.get('file_rule') == FILE_RULE or
                   reason in ('path_basename', 'member_basename')):
        return reason
    return file_reason(dict(row, source_family=row.get('family'), literal_url=row.get('url'),
                            minimized_witness=True), host)


def clean_witnesses(rows):
    """An unannotated copy of a blocked source position is not new evidence."""
    excluded = {(r['sha256'], r['locator']) for r in rows if file_witness(r)}
    if not excluded:
        return rows
    # An exact literal URL can resolve a contradictory older classification.
    # A mere OCR prefix or another unlinked copy cannot.
    return [r for r in rows if (r['sha256'], r['locator']) not in excluded
            or observed_url(r.get('url'), r['hostname'])]


def group_witnesses(rows):
    """Join identical sources transitively. Distinct channels do not prove authorship."""
    if not rows or len({(r['year'], r['hostname']) for r in rows}) != 1:
        raise ValueError('one exact host-year required')
    rows=clean_witnesses(rows)
    parent = list(range(len(rows)))

    def root(i):
        while i != parent[i]:
            parent[i] = parent[parent[i]]
            i = parent[i]
        return i

    seen = {}
    for i, row in enumerate(rows):
        for name in ('source', 'origin_issue', 'sha256', 'member_sha256', 'member_or_stream_sha256',
                     'context_sha256', 'message_sha256', 'message_id_hash'):
            value = row.get(name)
            if value:
                token = ('url' if name == 'source' else 'digest', value)
                parent[root(i)] = root(seen.setdefault(token, i))
    groups = {}
    for i, row in enumerate(rows):
        groups.setdefault(root(i), []).append(row)
    # One artifact cannot act as both sides of a corroboration.
    kinds, link_kinds, urls, prefixes = set(), set(), set(), set()
    evidence = []
    url_types, url_titles = {}, {}
    for identity, group in groups.items():
        records = sorted(group, key=lambda r: (not r['url'], r['kind'] == 'unknown',
                          not r.get('http_prefix'), r['sha256'], r['locator']))
        kind = next((r['kind'] for r in records if r['kind'] != 'unknown'), 'unknown')
        if kind != 'unknown':
            kinds.add(kind)
            if records[0]['url']:
                link_kinds.add(kind)
        urls.update(r['url'] for r in records if r['url'])
        for url in {r['url'] for r in records if r['url']}:
            for receipt in records:
                if receipt['url'] != url:
                    continue
                if receipt['kind'] != 'unknown':
                    url_types.setdefault(url, set()).add((identity, receipt['kind']))
                if receipt.get('publication_title'):
                    url_titles.setdefault(url, set()).add((identity, receipt['publication_title']))
        prefixes.update(r['http_prefix'] for r in records if r.get('http_prefix'))
        linked_urls = {r['url']: r for r in reversed(records) if r['url'] and r['url'] != records[0]['url']}
        evidence.append(dict(kind=kind, best=records[0], linked=len(records),
                             other_url_records=list(linked_urls.values())))
    def supported(pairs):
        return len({group for group, value in pairs}) > 1 and len({value for group, value in pairs}) > 1
    return dict(artifacts=len(groups), channels=sorted(kinds), cross=len(kinds) > 1,
                same_url_cross=sorted(u for u, v in url_types.items() if supported(v)),
                same_url_publications={u:sorted({title for _, title in v}) for u,v in url_titles.items() if supported(v)},
                url_channels=sorted(link_kinds), urls=sorted(urls), prefixes=sorted(prefixes),
                evidence=evidence)

