"""Stream dated public Usenet archive bodies. Keep literal links, no sender fields."""
from collections import Counter
from datetime import date
from email.utils import parsedate_to_datetime
import hashlib
from io import BytesIO
import re
from urllib.parse import unquote
from zipfile import ZipFile

from .core import HOST
from .recall_crosscheck import url_at

GROUP = re.compile(r"(?:comp|biz|misc|alt)(?:\.[a-z0-9][a-z0-9_+-]*)+")
SEP = re.compile(rb"^From -?[0-9]+\r?$", re.M)
DATE = re.compile(rb"^Date:[ \t]*([^\r\n]{1,150})\r?$", re.I | re.M)
NNTP = re.compile(rb"^NNTP-Posting-Date:[ \t]*([^\r\n]{1,150})\r?$", re.I | re.M)
WEB = re.compile(rb"(?i)(?:https?://|www[0-9]{0,3}\.)")
NAME = re.compile(rb"(?i)([a-z0-9][a-z0-9-]{0,62}(?:\.[a-z0-9][a-z0-9-]{0,62})+)(?![a-z0-9@_-]|\.[a-z0-9])")
PRIVATE = re.compile(r"(?i)(?:[<>@?#&\\\s]|/(?:~|users?/|home/|root/)|(?:key|password|secret|auth|token)=)")


def descriptor(group, row, index_digest):
    if not GROUP.fullmatch(group) or len(group)>150:
        raise ValueError('invalid group')
    filename = group + '.mbox.zip'
    if (row.get('name') != filename or row.get('private') or row.get('source') != 'original'
            or row.get('format') != 'ZIP' or not 0 < int(row['size']) <= 64*2**20
            or not re.fullmatch('[a-f0-9]{40}',row['sha1'])
            or not re.fullmatch('[a-f0-9]{64}', index_digest)):
        raise ValueError('unverified archive descriptor')
    item = 'usenet-' + group.partition('.')[0]
    return dict(group=group, source_url=f'https://archive.org/download/{item}/{filename}',
                index_url=f'https://archive.org/metadata/{item}/files',index_sha256=index_digest,
                source_family='usenet_archive_post',archive_bytes=int(row['size']),archive_sha1=row['sha1'])


def header_day(match):
    if not match:
        return None
    try:
        value = match[1].strip().decode('ascii')
        if re.match(r'^\d{4}-\d{2}-\d{2}\b', value):
            return date.fromisoformat(value[:10])
        return parsedate_to_datetime(value).date()
    except (UnicodeError, TypeError, OverflowError, ValueError, IndexError):
        return None


def scan_archive(raw, desc, baseline, *, max_expanded=350*2**20):
    """Best dated literal per archive and year/host. Never request a mentioned host."""
    if len(raw) != desc['archive_bytes'] or hashlib.sha1(raw).hexdigest()!=desc['archive_sha1']:
        raise ValueError('archive digest')
    source = dict(desc, sha256=hashlib.sha256(raw).hexdigest())
    stats = Counter()
    best, hit = {}, {}
    with ZipFile(BytesIO(raw)) as archive:
        files = [e for e in archive.infolist() if not e.is_dir()]
        if len(files)!=1 or not 0 < files[0].file_size <= max_expanded:
            raise ValueError('archive size or layout')
        member=files[0]
        if not re.fullmatch(r'[A-Za-z0-9_+./-]{1,230}',member.filename) or '..' in member.filename or member.filename.startswith('/'):
            raise ValueError('invalid archive member')
        body = archive.read(member)
        if len(body)!=member.file_size:
            raise ValueError('incomplete member')
        source.update(member=member.filename,member_sha256=hashlib.sha256(body).hexdigest(),
                      member_bytes=len(body))
    starts = [m.start() for m in SEP.finditer(body)] + [len(body)]
    for i,j in zip(starts, starts[1:]):
        stats['messages']+=1
        e=body.find(b'\n\n',i,min(j,i+65536))
        if e==-1:
            e=body.find(b'\r\n\r\n',i,min(j,i+65536))
        if e==-1:
            continue
        if not WEB.search(body,e+2,j):
            continue
        dm = DATE.search(body,i,e)
        pm = NNTP.search(body,i,e)
        day,posted = header_day(dm),header_day(pm)
        label='Date'
        if not day:
            day,dm,label=posted,pm,'NNTP-Posting-Date'
        if not day or not 1996<=day.year<=2001:
            continue
        stats['dated_web_messages']+=1
        last = -1
        for token in WEB.finditer(body,e+2,j):
            pos=token.start()
            if pos<last or body[pos-1] in b'0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-_@':
                continue
            protocol=token[0].lower().startswith(b'http')
            name=NAME.match(body,token.end() if protocol else pos,j)
            if not name:
                continue
            last=name.end()
            host=name[1].decode('ascii').lower()
            if not HOST.fullmatch(host) or len(host)>253:
                continue
            stats['mentions']+=1
            k=(day.year,host)
            if k not in hit:
                hit[k]=baseline(*k)
            if hit[k]:
                continue
            value=url_at(body,pos,host) if protocol else ''
            if PRIVATE.search(unquote(unquote(value))):
                value=''
            flags=['post_year_only']
            if posted and posted.year!=day.year:
                flags.append('message_year_differs_from_posting')
            rank=(bool(value),protocol,len(flags)==1,posted is not None)
            if k in best and best[k][0]>=rank:
                continue
            # Only the public hostname, URL and locating metadata leave memory.
            record=dict(source,year=day.year,hostname=host,raw_token=body[pos:name.end()].decode('ascii'),
                        role='url_hostname' if protocol else 'literal_www',byte_offset=pos,
                        hostname_offset=name.start(),field_date=day.isoformat(),date_field=label,date_offset=dm.start(1),
                        record_start=i,record_end=j,locator=f'{member.filename}:msg:{i}:byte:{pos}',
                        year_basis='Dated Usenet posting. The host is mentioned in the message body.',
                        year_evidence_for_target=False,flags=flags,
                        context_sha256=hashlib.sha256(b' '.join(body[max(e+2,pos-80):min(j,name.end()+80)].lower().split())).hexdigest())
            if value:
                record['literal_url']=value
            best[k]=(rank,record)
    if not stats['messages']:
        raise ValueError('unrecognized mailbox')
    rows = [best[k][1] for k in sorted(best)]
    for row in rows:
        at=row['byte_offset']
        raw_name=body[row['hostname_offset']:row['hostname_offset']+len(row['hostname'])]
        if (raw_name.lower()!=row['hostname'].encode() or not body.startswith(row['raw_token'].encode(),at)
                or not body.startswith(row.get('literal_url','').encode(),at)):
            raise ValueError('locator')
    stats.update(distinct=len(hit),in_baseline=sum(hit.values()),outside=len(rows),
                 literal_urls=sum('literal_url' in r for r in rows))
    return source,rows,dict(stats)
