"""Re-rank distinct archived sources without inventing a host, path, year or credit."""
from urllib.parse import urlsplit
from .recall_crosscheck import observed_url
import re


def address_key(url, host):
    if not observed_url(url,host):
        return None
    p=urlsplit(url)
    default=80 if p.scheme=='http' else 443
    return p.scheme,p.hostname,p.port or default,p.path or '/'


def category(r):
    family=r.get('family')
    if family in {'debian_bookmark_collection','new_debian_bookmarks'}:
        return 'bookmarks'
    if r.get('role')=='publisher announcement' and '/comp.os.linux.announce/' in r['source']:
        return 'announcement'
    if re.search(r'/linux-software-map/LSM[^/]*$',r['source'],re.I):
        return 'software'
    return r['kind']


def compare(rows):
    if not rows or len({(r['year'],r['hostname']) for r in rows})!=1:
        raise ValueError('mixed or missing host-year')
    result={}
    for group in rows:
        for r in [group['best'],*group.get('other_url_records',[])]:
            if (r['year'],r['hostname'])!=(group['year'],group['hostname']):
                raise ValueError('wrong receipt')
            u=address_key(r['url'],r['hostname'])
            if not u:continue
            kind=category(r)
            if kind=='unknown':continue
            result.setdefault(u,{}).setdefault(kind,r)
    matches=[]
    for _,kinds in result.items():
        if len(kinds)<2:continue
        for a in kinds:
            for b in kinds:
                if a>=b:continue
                x,y=kinds[a],kinds[b]
                if x['sha256']==y['sha256'] or x['source']==y['source']:
                    continue
                evidence=[x,y]
                mode='literal' if x['url']==y['url'] else 'default_port_or_root'
                matches.append(dict(match=mode,channels=[a,b],evidence=evidence))
    return matches


def replay_groups(group):
    return compare([dict(e,year=group['year'],hostname=group['hostname']) for e in group['evidence']])

