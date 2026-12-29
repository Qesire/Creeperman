"""Restricted, declarative rules for historical, explicitly dated link directories.

Data may select a list shape and a dated heading. It cannot supply code, a
regex, an alternate publisher, a year inferred from a URL, or a selector.
"""
from collections import Counter
from datetime import datetime
import hashlib
import html
import re
from urllib.parse import urlsplit

from .common import fingerprint,require
from .publisher_directories import _Page,_entry,_norm

RECIPE = "publisher-dated-links-v1"
DIRECTORY = re.compile(r"(?i)\b(?:links?|web\s*sites?|internet resources|web resources|web guide|"
                       r"web directory|web references|useful urls|link collection|bookmarks?|hotlist|liens|enlaces|verweise|"
                       r"linkliste|linksammlung|verzeichnisse|resources|favoriten|recursos|ligações|risorse)\b")
STAMP = re.compile(r"(?i)\b(?:last\s+(?:updated?|modified|revised|checked|reviewed)|updated on|"
                   r"as of|links (?:checked|updated|verified)|date of last update|stand|"
                   r"dernière mise à jour|zuletzt aktualisiert|letzte änderung|actualizado)\b"
                   r"\s*(?::|-|on|am)?\s*")
DATE = re.compile(r"(?i)(?:(?:199[6-9]|200[01])[-.,\s]+[A-Za-z]{3,9}[-.,\s]+\d{1,2}"
                  r"|(?:\d{1,2}[-./ ]+)?[A-Za-z]{3,9}[\s.,-]+(?:\d{1,2}[,\s-]+)?(?:199[6-9]|200[01])"
                  r"|(?:199[6-9]|200[01])[-./]\d{1,2}[-./]\d{1,2}|\d{1,2}[-./]\d{1,2}[-./](?:199[6-9]|200[01]))\b")
BLOCK = re.compile(r"(?i)\b(?:advertis\w*|sponsor\w*|archive copy|page not found|for sale|expired domain|"
                   r"link exchange|add your site|affiliate links|dead links|broken links|error 404|"
                   r"inactive sites|cached (?:copy|version))\b")
NAV = re.compile(r"(?i)^(?:home|main|about|email|contact|privacy|next|prev\w*|more|here|click here|"
                 r"back\b.*|return\b.*|top|go|link|site|web ?site|this page|more info|banner|download)$")
ALLOWED = {"com","edu","net","org","gov","int","mil","arpa"}


def stamp(text,*,legacy=False,scoped=False):
    # Ignore weekday prefixes only if the weekday matches the actual date.
    weekday = re.compile(r"(?i)\b(?:mon(?:day)?|tue(?:sday)?|wed(?:nesday)?|thu(?:rsday)?|"
                         r"fri(?:day)?|sat(?:urday)?|sun(?:day)?)\.?,?\s+")
    if not legacy:
        text = re.sub(r"(?i)(\blast (?:updated?|modified|revised))\s+on\s*:",r"\1:",text)
        for mark in list(STAMP.finditer(text))[::-1]:
            w=weekday.match(text,mark.end())
            if not w:
                continue
            # Common Unix date form prints the time of day between day
            # and year. Validate it before removing it for calendar parsing.
            clock=re.match(r"([A-Za-z]{3,9}\s+\d{1,2},?)\s+(\d{1,2}:\d{2}:\d{2})\s+(\d{4})\b",text[w.end():])
            if clock:
                try:
                    datetime.strptime(clock[2],"%H:%M:%S")
                except ValueError:
                    return
                text=text[:w.end()]+clock[1]+" "+clock[3]+text[w.end()+clock.end():]
            date=DATE.match(text,w.end())
            if not date:
                return
            clean=re.sub(r"[-./,\s]+"," ",date[0]).strip()
            for fmt in ("%d %B %Y","%d %b %Y","%b %d %Y","%B %d %Y","%Y %m %d","%d %m %Y","%m %d %Y"):
                try:
                    actual=datetime.strptime(clean,fmt)
                except ValueError:
                    continue
                if actual.strftime("%a").casefold()==w[0][:3].casefold():
                    text=text[:w.start()]+text[w.end():]
                    break
            else:
                return
    text = re.sub(r"(?i)\b(\d{1,2})(?:st|nd|rd|th)\b",r"\1",text)
    marks = [m for m in STAMP.finditer(text)
             if re.match(r"(?i)(?:[0-9]|[a-z]{3,9}[ ,.-]+[0-9])",text[m.end():])]
    if not marks or (not scoped and len(marks)>3):
        return
    years,locations = set(),[]
    for mark in marks:
        match = DATE.match(text,mark.end())
        if not match:
            return
        clean = re.sub(r"[-./,\s]+"," ",match[0]).strip()
        for fmt in ("%d %B %Y","%d %b %Y","%b %d %Y","%B %d %Y","%B %Y","%b %Y",
                    "%Y %m %d","%d %m %Y","%m %d %Y","%Y %B %d","%Y %b %d"):
            try:
                date = datetime.strptime(clean,fmt)
            except ValueError:
                continue
            years.add(date.year)
            locations.append(text[mark.start():match.end()])
            break
        else:
            return
    if len(years)==1:
        return next(iter(years))," / ".join(locations)


def content(raw):
    try:
        text = raw.decode("utf8")
    except UnicodeDecodeError:
        text = raw.decode("latin1")
    page = _Page(text.encode())
    page.sha256 = hashlib.sha256(raw).hexdigest()
    return text,page


def dated_section(url,page,title,*,scoped=False):
    """Infer a month/list rule from the publisher's title, h1 and actual daily list headers."""
    matched=re.fullmatch(r"New links in ([A-Za-z]+) (199[6-9]|200[01])",title,re.I)
    if not matched or [page.text(h).casefold() for h in page.find("h1")]!=[title.casefold()]:
        return None,[]
    try:
        edition=datetime.strptime(matched[1]+" "+matched[2],"%B %Y")
    except ValueError:
        return None,[]
    host=urlsplit(url).hostname.removeprefix("www.")
    previous=32
    days=[]
    items=[]
    domains=set()
    typed=[]
    day=None
    group=None
    for tag in page.tags:
        if scoped and group and tag.start>=group.end:
            group=day=None
        if tag.tag in ("hr","address","h2","h3"):
            day=group=None
        if tag.tag in ("strong","b") and not group:
            value = page.text(tag)
            try:
                date = datetime.strptime(value,"%B %d, %Y")
            except ValueError:
                continue
            if date.month!=edition.month or date.year!=edition.year or date.day>=previous:
                return None,[]
            day=date.date().isoformat()
            location_day=tag.at
            days.append(day)
            previous=date.day
        if tag.tag=="ul":
            if group:
                return None,[]
            group=tag if day else None
        if group and tag.start>=group.end:
            group=day=None
        if not group or tag.tag!="li" or tag.start+1>=group.end:
            continue
        link = page.tags[tag.start+1]
        prefix = _norm("".join(page.parts[tag.text_start:link.text_start]))
        if link.tag!="a" or prefix and not re.fullmatch(
                r"(?i)(?:group|project|laboratory|institute|organization|organisation|web site|homepage|resource|centre|center|site):",prefix):
            continue
        href=link.attrs.get("href") or ""
        label=page.text(link)
        if scoped:
            hostname=_website(link,label,host,edition.year)
            if (not hostname or hostname in domains or
                re.match(r"(?i)(image|gif|photo|paper|pdf|here|schedule|announcement|flyer|call for papers)\b",label)):
                continue
            item=_entry(page,url,link,RECIPE,edition.year,listing=label,edition=day,
                        entry_location=(prefix+" named site at " if prefix else "First named site in list item at ")+link.at,
                        date_basis=title+" / publisher's daily heading "+day+" at "+location_day)
            if item:
                domains.add(hostname)
                items.append(item)
                typed.append(prefix.casefold())
            continue
        if (not href.startswith("http://") or not 2<=len(label)<=135 or
            not re.search("[A-Za-z]{2}",label) or NAV.fullmatch(label) or BLOCK.search(label)
            or re.match(r"(?i)image|gif|photo|paper|pdf|here|schedule|announcement|flyer|call for papers",label)
            or any(k in link.attrs for k in ("onclick","download","hidden"))):
            continue
        try:
            ref=urlsplit(href)
            hostname=ref.hostname
            if (not hostname or ref.port or ref.username or ref.password or ref.fragment or ref.query
                or not re.fullmatch(r"[a-z0-9.-]+\.[a-z]{2,5}",hostname)
                or hostname==host or hostname.endswith("."+host) or hostname in domains
                or (len(hostname.split(".")[-1])!=2 and hostname.split(".")[-1] not in ALLOWED)
                or not re.fullmatch(r"(?:/[~A-Za-z0-9_.+-]+){0,8}/(?:[a-zA-Z0-9_+-]*home\.html?|index\.html?)?",ref.path or "/",re.I)):
                continue
        except ValueError:
            continue
        location = (prefix+" named site at " if prefix else "First named site in list item at ")+link.at
        item=_entry(page,url,link,RECIPE,edition.year,listing=label,edition=day,
                    entry_location=location,date_basis=title+" / publisher's daily heading "+day)
        if item:
            domains.add(hostname)
            items.append(item)
            typed.append(prefix.casefold())
    if scoped:
        return _scoped_rule(url,page,title,[("daily/ul/li/"+p+"a",v) for p,v in zip(typed,items)],days)
    # A single day's named section still has a holdout when its type is
    # repeated on independent targets and multiple dates validate the calendar.
    frequency = Counter(typed)
    pairs=[(p,v) for p,v in zip(typed,items) if not p or frequency[p]>=2]
    items=[v for p,v in pairs]
    repeated = any(p for p,v in pairs)
    if len(days)<2 or len(items)>350:
        return None,[]
    if len({v["witness"]["edition"] for v in items})<2 or len(items)<3:
        if not repeated or len({p for p,v in pairs})!=1 or len(items)<2:
            return None,[]
    rule=dict(recipe=RECIPE,source=url,sha256=page.sha256,title=title,edition=edition.year,
              date_basis=days,shapes=sorted({"daily/ul/li/"+p+"a" for p,v in pairs}),selectors=fingerprint(items),
              train=(len(items)+1)//2,holdout=len(items)//2)
    return rule,items


def consistent_edition(text,year,locator):
    """Distinguish a projected deadline or topic from a conflicting publication date."""
    future=list(re.finditer(r"(?<!\d)(?:199[6-9]|20[0-3]\d)(?!\d)",text))
    future=[m for m in future if int(m[0])>year]
    if not future:
        return True
    # A publisher can explicitly repeat the same publication date. Do not
    # let a topical identifier or product name overrule both masthead fields.
    labels=locator.split(" / ")
    stamps=[DATE.search(x) for x in labels]
    repeated=(len(stamps)>=2 and all(stamps) and len({m[0].casefold() for m in stamps})==1
              and all(re.search(r"(?i)\blast\s+(?:updated?|modified|revised)\b",x) for x in labels))
    for m in future:
        before=text[max(0,m.start()-70):m.start()]
        after=text[m.end():m.end()+36]
        if re.search(r"(?i)(?:copyright|©|\(c\)|\bupdated?|\brevised|\bpublished|\bmodified|\bcreated|"
                     r"\bchecked|\bedition|\bwritten|\bposted|\baccessed|as of|maintenance).{0,32}$",before):
            return False
        if re.search(r"(?i)(?:\bby|\bafter the end of|\bbefore|\bplanned for|\bdeadline for)\s*$",before):
            continue
        if (m[0]=="2000" and repeated and
                re.search(r"(?i)\b(?:year\s*2000|y2k)\b",text[:240])):
            if re.search(r"(?i)\b(?:jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)[a-z]*\s*[\d, ]*$",before):
                return False
            if re.match(r"[-./]\d{1,2}[-./]\d",after):
                return False
            continue
        return False
    return True


def bookmark_list(url,page,title,*,scoped=False):
    """Use the publisher's per-item ADD_DATE, never the export time or folder date."""
    from datetime import timezone,timedelta
    host=urlsplit(url).hostname.removeprefix("www.")
    items=[]
    seen=set()
    anchors=page.find("a")
    # Migrated browser files sometimes retain a 1990s ADD_DATE after an
    # address was edited much later. Check the anchor's own chronology.
    def era(tag,name):
        value=tag.attrs.get(name) or ""
        if value in ("","0"):
            return 0
        return (datetime.fromtimestamp(int(value),timezone.utc).year
                if re.fullmatch(r"\d{8,10}",value) else -1)
    newer=not scoped and any(era(a,k)>2001 for a in anchors for k in ("last_modified","last_visit","add_date"))
    for anchor in anchors:
        if anchor.start==0 or page.tags[anchor.start-1].tag!="dt":
            continue
        parent=page.tags[anchor.start-1]
        if _norm("".join(page.parts[parent.text_start:anchor.text_start])):
            continue
        raw=anchor.attrs.get("add_date") or ""
        href=anchor.attrs.get("href") or ""
        label=page.text(anchor)
        if (not re.fullmatch(r"\d{9,10}",raw) or not href.lower().startswith(("http://","https://"))
            or not 2<=len(label)<=160 or not re.search(r"[^\W\d_]{2}",label)
            or NAV.fullmatch(label) or BLOCK.search(label) or label.startswith(("http://","https://"))
            or set(anchor.attrs).intersection(("onclick","download","hidden","private"))
            or re.search(r"(?i)\[(?:N/A|closed|dead)\]",label)):
            continue
        changed=era(anchor,"last_modified")
        visited=era(anchor,"last_visit")
        if (changed<0 or changed>2001 or visited<0 or not scoped and visited>2001
                or newer and not 1996<=visited<=2001):
            continue
        stamp=datetime.fromtimestamp(int(raw),timezone.utc)
        year=stamp.year
        if (not 1996<=year<=2001 or (stamp-timedelta(hours=12)).year!=year
                or (stamp+timedelta(hours=14)).year!=year):
            continue
        if scoped:
            dst=_website(anchor,label,host,year)
            if not dst or (year,dst) in seen or changed>year:
                continue
            item=_entry(page,url,anchor,RECIPE,year,listing=label,edition=stamp.date().isoformat(),
                        entry_location="Named bookmark at "+anchor.at,
                        date_basis=title[:100]+" / ADD_DATE="+raw+" at "+anchor.at+" / "+stamp.isoformat(),
                        last_modified=changed,last_visit=visited)
            if item:
                items.append(item)
                seen.add((year,dst))
            continue
        try:
            ref=urlsplit(href)
            dst=ref.hostname
            if (not dst or not re.fullmatch(r"[a-z0-9.-]+\.[a-z]{2,5}",dst)
                    or dst==host or dst.endswith("."+host) or ref.query or ref.fragment
                    or ref.username or ref.password or ref.port or (year,dst) in seen
                    or len(dst.split(".")[-1])!=2 and dst.split(".")[-1] not in ALLOWED
                    or not re.fullmatch(r"(?:/[\w~.+-]+){0,6}/(?:(?:index|home|default)\.(?:s?html?|asp|php))?",
                                        ref.path or "/",re.I)):
                continue
        except ValueError:
            continue
        item=_entry(page,url,anchor,RECIPE,year,listing=label,edition=stamp.date().isoformat(),
                    entry_location="Named bookmark at "+anchor.at,
                    date_basis=title[:100]+" / ADD_DATE="+raw+" / "+stamp.isoformat())
        if item:
            items.append(item)
            seen.add((year,dst))
    if scoped:
        return _scoped_rule(url,page,title,[("dt/a[add_date]",v) for v in items],"Per-bookmark ADD_DATE (UTC)")
    if len(items)<2:
        return None,[]
    years=sorted({item["year"] for item in items})
    rule=dict(recipe=RECIPE,source=url,sha256=page.sha256,title=title[:180],edition=years[0],
              years=years,date_basis="Per-bookmark ADD_DATE (UTC)",shapes=["dt/a[add_date]"],
              selectors=fingerprint(items),train=(len(items)+1)//2,holdout=len(items)//2,
              structure_version=2)
    return rule,items


_HEADINGS={"h1","h2","h3","h4","h5","h6"}
_RECORDS={"li","dt","dd","tr"}
_BLOCKS=_HEADINGS | _RECORDS | {"p","div","br","hr","address","section","article","ul","ol","dl","td","title","body","table"}
_LIST_HEADING=re.compile(r"(?i)\bsites?\b|链接|連結|网站|網站|目录|目錄|リンク")
_TARGET_YEAR=re.compile(r"(?<!\d)(?:199[6-9]|20[0-3]\d)(?!\d)")
_REWRITE=re.compile(r"(?i)(?:^|/)(?:redir(?:ect)?|click(?:thru)?|tracking|out|goto)(?:[./?]|$)|"
                    r"[?&](?:url|redirect|dest(?:ination)?|next|target|goto)=|https?(?:%3a|:)(?:%2f|/){2}")
_ASSET=re.compile(r"(?i)\.(?:pdf|rtf|docx?|xlsx?|zip|gif|png|jpe?g|svg|mp[34]|exe|gz|txt|avi|wav|css|js)$")


def _website(link,label,site,year):
    """Retain literal navigational addresses, including interior web pages."""
    href=link.attrs.get("href") or ""
    if (not href.lower().startswith(("https://","http://")) or not 2<=len(label)<=160
        or not re.search(r"[^\W\d_]{2}",label) or NAV.fullmatch(label)
        or label.casefold().startswith(("http:","https:","www."))
        or set(link.attrs).intersection(("onclick","download","hidden","private"))
        or "sponsored" in (link.attrs.get("rel") or "").lower().split()
        or BLOCK.search(label+" "+href) or any(int(y)>year for y in _TARGET_YEAR.findall(label))
        or re.search(r"(?i)\[\s*(?:n/?a|unavailable|dead|defunct|offline|closed)\s*\]",label)):
        return None
    try:
        target=urlsplit(href)
        host=target.hostname
        if (not host or target.port or target.username is not None or target.password is not None
            or not re.fullmatch(r"[a-z0-9.-]+\.[a-z]{2,5}",host)
            or host==site or host.endswith("."+site) or site.endswith("."+host)
            or (host.split(".")[-1] not in ALLOWED and len(host.split(".")[-1])!=2)
            or _ASSET.search(target.path) or _REWRITE.search(target.path+"?"+target.query)
            or any(int(y)>year for y in re.findall(r"/((?:19|20)\d\d)(?=/)",target.path))):
            return None
        return host
    except ValueError:
        return None


def _scoped_rule(url,page,title,choices,date_basis):
    if not choices:
        return None,[]
    items=[v for k,v in choices]
    years=sorted({v["year"] for v in items})
    # Keep the count fields readable by the existing pretest. Both subsets
    # come from this document and never qualify a template for other pages.
    counts=Counter(k for k,v in choices)
    split=sum(n//2 for n in counts.values())
    rule=dict(recipe=RECIPE,source=url,sha256=page.sha256,title=title[:180],
              edition=years[0],date_basis=date_basis,shapes=sorted(counts),
              selectors=fingerprint(items),train=len(items)-split,holdout=split,
              structure_version=3,validation="single_document_native_replay")
    if len(years)>1 or "dt/a[add_date]" in counts:
        rule["years"]=years
    return rule,items


def _scope_map(page,title,section):
    """Bind date claims before selecting targets. No dates cross a list item or sibling heading."""
    # Use text boundaries, not lines. A one-line document can contain an
    # entire collection. Omitted </li> end tags are common before HTML 4.
    edges={0,len(page.parts)}
    parts=list(page.parts)
    for t in page.tags:
        if t.tag in _BLOCKS:
            edges.update((t.text_start,t.text_end))
        if t.tag=="a":
            # A listed site's own title is never the publisher's date.
            for i in range(t.text_start,t.text_end):
                parts[i]=""
    by_anchor={}
    subjects={}
    stamps={}
    invalid=set()
    ambiguous=set()
    row_links=Counter()
    subjects[None]=[]
    current=None
    record=None
    stack=[]
    cursor=0
    edges=sorted(edges)
    for lo,hi in zip(edges,edges[1:]):
        here=[]
        while cursor<len(page.tags) and page.tags[cursor].text_start<hi:
            t=page.tags[cursor]
            cursor+=1
            if t.tag in _HEADINGS:
                current=t if t.tag!="h1" else None
                record=None
            if t.tag in _RECORDS:
                record=t
            if t.tag in _BLOCKS:
                while stack and stack[-1].end<=t.start:
                    stack.pop()
                stack.append(t)
            if t.tag=="a":
                here.append(t)
        while stack and stack[-1].text_end<=lo:
            stack.pop()
        if record and record.text_end<=lo:
            record=None
        block=stack[-1] if stack else None
        text=_norm(" ".join(parts[lo:hi]))
        # Dates in a row or in an anchor-bearing paragraph are local. A
        # standalone row may be the only item in a publisher's list.
        owner=record or (here[0] if here else None)
        scope=owner if owner else current
        key=scope.start if scope else None
        for link in here:
            by_anchor[link.start]=(key,current.start if current else None)
            row_links[key]+=1
        subjects.setdefault(key,[]).append(text)
        if owner and BLOCK.search(text):
            invalid.add(key)
        if not text or (block and block.tag=="title"):
            continue
        heading=current and page.text(current)
        if not owner and (not current or current is block):
            label=heading or title
            text=re.sub(r"^"+re.escape(label)+r"[\s,:.-]+(?=(?:updated|modified|revised)\b)",
                        "Last ",text,flags=re.I)
        marker=STAMP.search(text)
        if not marker:
            continue
        prefix=text[:marker.start()].strip(" ;,.():-–—|")
        precise=bool(re.fullmatch(r"(?i)(?:this |the )?(?:web ?page|page|directory|links? (?:page|list)|bookmark list)(?: was)?",prefix))
        if owner:
            if prefix and not re.fullmatch(r"(?i)(?:this [\w -]{1,36} only|(?:this )?(?:entry|site|listing)(?: was)?)",prefix):
                continue
        elif precise:
            key=None
        elif prefix and prefix.casefold() not in (title.casefold(),(heading or "").casefold()):
            continue
        elif current and not (DIRECTORY.search(heading) or _LIST_HEADING.search(heading)
                or section and section[0]<=current.start<section[1] and
                re.fullmatch(r"[A-Z][.)]\s+.{3,115}",heading)):
            continue
        found=stamp(text,scoped=True)
        if not found:
            invalid.add(key)
            continue
        year,basis=found
        kind="entry" if owner else "section" if key is not None else "page"
        location=(block or scope)
        at=location.tag+" "+location.at if location else "document text "+str(lo)
        stamps.setdefault(key,[]).append((year,basis,kind+" at "+at))
    valid={}
    for key,n in row_links.items():
        if n>1 and key in stamps:
            ambiguous.add(key)
    invalid.update(ambiguous)
    for key,claims in stamps.items():
        years={year for year,basis,origin in claims}
        if len(years)!=1:
            invalid.add(key)
            continue
        year=claims[0][0]
        locator=" / ".join(c[1] for c in claims)
        if not consistent_edition(" ".join(subjects[key]),year,locator):
            invalid.add(key)
            continue
        valid[key]=(year,claims[0][2]+" / "+claims[0][1])
    checked={}
    def consistent(key,year,locator):
        token=(key,year,locator)
        if token not in checked:
            checked[token]=consistent_edition(" ".join(subjects.get(key,())),year,locator)
        return checked[token]
    for start,(local,chapter) in by_anchor.items():
        chain=(local,chapter,None)
        chosen=next((k for k in chain if k in valid or k in invalid),None)
        if chosen in invalid or chosen not in valid:
            by_anchor[start]=None
            continue
        year,locator=valid[chosen]
        if any(k!=chosen and k not in valid and not consistent(k,year,locator)
               for k in (local,chapter) if k is not None):
            by_anchor[start]=None
            continue
        by_anchor[start]=(year,locator)
    return by_anchor


def _scoped_entries(url,page,title,section):
    mapped=_scope_map(page,title,section)
    site=urlsplit(url).hostname.removeprefix("www.")
    seen=set()
    choices=[]
    suspect=False
    # Position-bound structural selection, independent of physical wrapping.
    for link in page.tags:
        if link.tag in _HEADINGS:
            suspect=bool(BLOCK.search(page.text(link)))
        if link.tag!="a" or suspect or not mapped.get(link.start):
            continue
        if section and not section[0]<=link.start<section[1]:
            continue
        year,locator=mapped[link.start]
        label=page.text(link)
        host=_website(link,label,site,year)
        if not host or (year,host) in seen:
            continue
        i=link.start-1
        while i>=0 and page.tags[i].tag in ("b","i","font","strong","em","span"):
            i-=1
        if i<0 or page.tags[i].tag not in ("li","dt","dd","td","p","br","ul","ol","dl"):
            continue
        parent=page.tags[i]
        if _norm("".join(page.parts[parent.text_start:link.text_start])):
            continue
        # A nested image, secondary link or script is not a plain, visible name.
        if any(child.tag not in ("b","i","font","strong","em","span")
               for child in page.tags[link.start+1:link.end]):
            continue
        value=_entry(page,url,link,RECIPE,year,listing=label,edition=str(year),
                     entry_location="Named list item at "+link.at,
                     date_basis=title[:170]+" / "+locator)
        if value:
            seen.add((year,host))
            choices.append((parent.tag,value))
    return _scoped_rule(url,page,title,choices,"Scoped publisher date in each witness")


def derive(url,raw,*,legacy=False,structure_version=3):
    scoped=not legacy and structure_version==3
    if not raw or len(raw)>(900000 if legacy else 4*2**20) or b"\x00" in raw:
        return None,[]
    text,page = content(raw)
    title = page.title()
    headings = [title]+[page.text(x) for x in page.find("h1")]
    if not title and not legacy and not page.find("title") and len(headings)==2:
        title=headings[1]
    section=None
    def directory_name(h):
        return (DIRECTORY.search(h) and 4<=len(h)<=180 or
                scoped and _LIST_HEADING.search(h) and 2<=len(h)<=180)
    if not title or not any(directory_name(h) for h in headings):
        # A document title may be an opaque export ID. A precise, visible
        # section title only dates the list within its own heading range.
        candidates=[h for h in page.find("h2") if directory_name(page.text(h))
                    and not BLOCK.search(page.text(h))]
        if legacy or len(candidates)!=1:
            return None,[]
        first=candidates[0]
        end=len(page.tags)
        chapter=0
        for marker in page.tags[first.end:]:
            if marker.tag not in ("h1","h2","h3","h4"):
                continue
            text_label=page.text(marker)
            item=re.fullmatch(r"([A-Z])[.)]\s+(.{3,115})",text_label)
            if (marker.tag!="h1" and item and ord(item[1])==65+chapter
                    and not BLOCK.search(text_label)):
                chapter+=1
                continue
            if marker.tag in ("h1","h2"):
                end=marker.start
                break
        section=(first.end,end)
        title=page.text(first)
    bases = [x.attrs["href"] for x in page.find("base") if "href" in x.attrs]
    # A relocated document may name its old URL. Absolute hrefs are independent
    # of that base. Never resolve a relative reference through the old URL.
    if bases and (len(bases)!=1 or not str(bases[0]).startswith(("http://","https://"))
                  or urlsplit(bases[0]).path!=urlsplit(url).path):
        return None,[]
    if (not legacy and not BLOCK.search(title)
            and re.match(r"(?i)^\s*<!DOCTYPE\s+NETSCAPE-Bookmark-file-1\s*>",text)):
        return bookmark_list(url,page,title,scoped=scoped)
    visible = _norm(" ".join(page.parts))
    if (any(BLOCK.search(h) for h in headings) or re.search(
            r"(?i)\b(?:domain (?:is )?for sale|expired domain|page not found|error 404)\b",visible)
            or not scoped and re.search(r"(?i)\bsponsored links\b",visible)):
        return None,[]
    # Other templates need a publisher-level edition or daily heading.
    if re.match(r"(?i)^new links in ",title):
        return dated_section(url,page,title,scoped=scoped)
    if scoped:
        return _scoped_entries(url,page,title,section)
    # The directory title may be repeated beside its date in an early
    # masthead. Do not borrow an update from the title of a listed site.
    if not legacy and DIRECTORY.search(title):
        header=re.compile(re.escape(title)+r"[\s,:.-]+(?:updated|modified|revised)\s*[_:\-]?\s*",re.I)
        mast=header.search(visible,0,360)
        if mast and DATE.match(visible,mast.end()):
            visible=visible[:mast.start()]+title+" last updated "+visible[mast.end():]
    found = stamp(visible,legacy=legacy)
    if not found:
        return None,[]
    year,locator = found
    dates = list(page.parts)
    for anchor in page.find("a"):
        label=page.text(anchor)
        # A product or project title is not the publisher's page revision.
        # Keep the year check for that individual entry below.
        if (re.fullmatch(r"(?i)year 2000(?: (?:sidebar|resources|links|problem))?",label)
            or not legacy and re.search(r"(?<!\d)20[0-3]\d(?!\d)",label)
            and not re.search(r"(?i)\b(?:update\w*|revised|modified|posted|copyright|edition|archive\w*|added|new)\b|©",label)):
            for i in range(anchor.text_start,anchor.text_end):
                dates[i]=""
    chronological=" ".join(dates)
    if legacy:
        if any(int(y)>year for y in re.findall(r"(?<!\d)(?:199[6-9]|20[0-3]\d)(?!\d)",chronological)):
            return None,[]
    elif not consistent_edition(chronological,year,locator):
        return None,[]
    if not 1996<=year<=2001:
        return None,[]
    site = urlsplit(url).hostname.removeprefix("www.")
    hosts, choices = set(), []
    lines = text.split("\n")
    suspect_section = False
    for link in page.tags:
        if link.tag in ("h1","h2","h3","h4","h5","h6"):
            suspect_section = bool(BLOCK.search(page.text(link)))
        if section and not (section[0]<=link.start<section[1]):
            continue
        if link.tag!="a" or suspect_section:
            continue
        label = page.text(link)
        href = link.attrs.get("href") or ""
        if not (3<=len(label)<=155 and re.search(r"[A-Za-z]{2}",label) and
                href.lower().startswith("http://") and not NAV.fullmatch(label) and
                not label.lower().startswith(("http:","www.")) and "?" not in href and
                not set(link.attrs).intersection(("onclick","download","hidden"))):
            continue
        try:
            target = urlsplit(href)
            host = target.hostname
            if (not host or target.port or target.username or target.password or host.endswith(".")
                or not re.fullmatch(r"[a-z0-9.-]+\.[a-z]{2,5}",host)
                or host==site or host.endswith("."+site) or site.endswith("."+host)
                or (host.split(".")[-1] not in ALLOWED and len(host.split(".")[-1])!=2)
                or not re.fullmatch(r"(?:/|/(?:index|default|home)\.html?|/(?:~?[A-Za-z0-9_.-]+/){1,4}(?:(?:index|default|home)\.html?)?)?",target.path,re.I)
                or (target.path.count("/")>1 and
                    (legacy or (target.path.count("/")>2 and "/~" not in target.path)) and
                    not re.search(r"(?i)\b(?:page|site|website|web|homepage|home page|portal|guide|official|links)\b",label))
                or target.fragment):
                continue
        except ValueError:
            continue
        if not legacy and re.search(r"(?i)\[\s*(?:n/?a|unavailable|dead|defunct|offline|closed)\s*\]",label):
            continue
        # Cross-check a flat, literal anchor with a separate lexical reader.
        line,col = link.pos
        if BLOCK.search(label+" "+href+" "+lines[line-1][:1024]) or any(
                int(y)>year for y in re.findall(r"(?<!\d)(?:199[6-9]|20[0-3]\d)(?!\d)",label)):
            continue
        source = "\n".join(lines[line-1:line+1])[col:]
        # Formatting wrappers may surround the visible name. Do not strip
        # extra images, hidden markup, script or another anchor.
        literal = re.match(r'(?i)<a\s+([^<>]{1,480})>\s*(?:<(?:font|b|i|strong)\b[^<>]*>\s*)?'
                           r'([^<>]{1,200}?)(?:</(?:font|b|i|strong)>\s*)?</a\s*>',source)
        if not literal or html.unescape(_norm(literal[2]))!=label:
            continue
        refs = re.findall(r'''(?i)(?:^|\s)href\s*=\s*["']?([^"'\s>]+)''',literal[1])
        if refs!=[href]:
            continue
        # Keep list entries, never a reference in a sentence.
        prefix = lines[line-1][:col].strip()
        match = re.search(r"(?i)<(li|dt|dd|td|p|br|ul|ol|dl)\b[^<>]*>\s*(?:<(?:b|i|font|strong)\b[^<>]*>\s*)*$",prefix)
        if not match and prefix:
            continue
        if not match and not re.search(r"(?i)</?(?:ul|ol|li|dt|dl|td|dd|br|p)\b[^<>]*>\s*$",
                                        "\n".join(lines[max(0,line-3):line-1])):
            continue
        shape = match[1].lower() if match else "line"
        value = _entry(page,url,link,RECIPE,year,listing=label,edition=str(year),
                       entry_location="Named list item at "+link.at,
                       date_basis=title[:170]+" / "+locator)
        if value and host not in hosts:
            hosts.add(host)
            choices.append((shape,value))
    if legacy:
        train = Counter(k for k,v in choices[::2])
        test = Counter(k for k,v in choices[1::2])
        shapes = sorted(k for k in train if test[k] and train[k]+test[k]>=3)
    else:
        # Split within each structure. Alternating dt/li entries must not
        # accidentally put all dt into training and all li into validation.
        counts = Counter(k for k,v in choices)
        train = {k:(n+1)//2 for k,n in counts.items()}
        test = {k:n//2 for k,n in counts.items()}
        shapes = sorted(k for k in counts if test[k])
    items = [v for k,v in choices if k in shapes]
    if not items or (legacy and not 4<=len(items)<=450):
        return None,[]
    rule = dict(recipe=RECIPE,source=url,sha256=page.sha256,title=title[:180],edition=year,
                date_basis=locator,shapes=shapes,selectors=fingerprint(items),
                train=sum(train[k] for k in shapes),holdout=sum(test[k] for k in shapes))
    if not legacy:
        rule["structure_version"]=2
    return rule,items


# Lower bounds only. A later URL on an old page cannot establish the
# presence of that exact host before delegation. No rewriting to a guess.
# https://eurid.eu/media/filer_public/3b/48/3b48644a-821a-4fdc-bd7c-48188ec1753a/annual_2006.pdf#page=5
# https://www.iana.org/domains/root/db/exchange.html
DELEGATION_FLOOR = {"eu":2005, "exchange":2014}


def predates_delegation(host,year):
    suffix=host.rstrip(".").lower().rsplit(".",1)[-1]
    return type(year) is int and year<DELEGATION_FLOOR.get(suffix,0)


def identity_conflict(entry):
    """Keep a literal URL, but withhold a probable typo rather than silently rewriting it."""
    label = entry["witness"].get("listing","")
    words = re.findall(r"[a-z0-9]+",label.casefold())
    names = {word for word in words if len(word)>=4}
    split = re.findall(r"[a-z0-9]+",re.sub(r"\bdatabase\b","data base",label.casefold()))
    for tokens in (words,split):
        if 3<=len(tokens)<=10:
            names.add("".join(w[0] for w in tokens))
    labels = {part for part in entry["selector"]["hostname"].lower().split(".")[:-1] if len(part)>=4}
    if names & labels:
        return False
    return any(name[:n]+name[n+1]+name[n]+name[n+2:] in labels
               for name in names if 4<=len(name)<=40 for n in range(len(name)-1))


def matches(url,body,rule):
    current,rows = derive(url,body,legacy="structure_version" not in rule,
                          structure_version=rule.get("structure_version",1))
    require(current and current==rule,"source, date or list structure changed")
    return rows
