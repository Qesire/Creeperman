"""Restricted, declarative rules for historical, explicitly dated link directories.

Data may select a list shape and a dated heading. It cannot supply code, a
regex, an alternate publisher, a year inferred from a URL, or a selector.
"""
from collections import Counter
from functools import lru_cache
from datetime import datetime
import hashlib
import html
import re
from types import SimpleNamespace
from urllib.parse import urlsplit

from ..core import YEARS,url_host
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
VERSION = 12
_STAMP_V4 = re.compile(STAMP.pattern+r"|(?:最后更新|最後更新|最終更新(?:日)?|更新日期)\s*[:：]?\s*")
_MOVED = re.compile(r"(?i)\b(?:(?:has |have |now )?(?:moved|relocated|migrated) (?:to|from|here)|"
                    r"new (?:web )?(?:address|url|domain)|(?:address|url|domain) (?:has )?changed)\b"
                    r"|迁至|遷至|迁移至|移転先|新网址|新網址")


def stamp(text,*,legacy=False,scoped=False,version=3):
    marker = _STAMP_V4 if version>=4 else STAMP
    # Ignore weekday prefixes only if the weekday matches the actual date.
    weekday = re.compile(r"(?i)\b(?:mon(?:day)?|tue(?:sday)?|wed(?:nesday)?|thu(?:rsday)?|"
                         r"fri(?:day)?|sat(?:urday)?|sun(?:day)?)\.?,?\s+")
    if not legacy:
        text = re.sub(r"(?i)(\blast (?:updated?|modified|revised))\s+on\s*:",r"\1:",text)
        for mark in list(marker.finditer(text))[::-1]:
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
    marks = [m for m in marker.finditer(text)
             if re.match(r"(?i)(?:[0-9]|[a-z]{3,9}[ ,.-]+[0-9])",text[m.end():])]
    if not marks or (not scoped and len(marks)>3):
        return
    years,locations = set(),[]
    for mark in marks:
        if version>=4:
            # Preserve the published precision. Never use the beginning of a
            # range, an impossible calendar date, or part of a longer number.
            precise=re.fullmatch(r"(199[6-9]|200[01])(?:年(?:(\d{1,2})月(?:(\d{1,2})日)?)?)?[\s.)。]*",
                                 text[mark.end():])
            if precise:
                try:
                    datetime(int(precise[1]),int(precise[2] or 1),int(precise[3] or 1))
                except ValueError:
                    return
                years.add(int(precise[1]))
                locations.append(text[mark.start():].strip())
                continue
        match = DATE.match(text,mark.end())
        if not match:
            return
        if version>=4 and re.match(r"(?i)\s*(?:[–—-]|to\b|through\b)\s*(?:\d|[a-z]{3,9}\s+\d)",text[match.end():]):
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


class _Original(_Page):
    """Track native file declarations as HTML tokens, never text in an example."""
    def __init__(self,raw,*,version=11):
        self.version=version
        self.declarations=[]
        self.generator=None
        self.publication_contact=None
        self.masthead_date=False
        self.issue_line=None
        self.daily={}
        self.signatures=[]
        self.text_nodes={}
        super().__init__(raw)

    def handle_starttag(self,tag,attrs):
        if self.version<12 or tag not in {"footer","aside"}:
            return super().handle_starttag(tag,attrs)
        # The shared parser discards footers, including publisher signatures.
        # Preserve their text for attribution only. Keep the same hidden and
        # duplicate-attribute checks as every visible block.
        super().handle_starttag("div",attrs)
        _,item=self.stack[-1]
        self.stack[-1]=(tag,item)
        if item:
            item.tag=tag

    def _pop(self):
        tag,item=self.stack[-1]
        super()._pop()
        if self.version>=12 and item and tag in {"footer","aside"}:
            # A signature can identify responsibility, but a sidebar's
            # heading, edition, links and metadata cannot date the article.
            if not any(t in _RECORDS|{"section","article","a"} for t,_ in self.stack):
                for note in self.tags[item.start:]:
                    if 0<note.text_end-note.text_start<=180:
                        self.signatures.append((note,self.text(note)))
            del self.tags[item.start:]
            for i in range(item.text_start,item.text_end):
                self.parts[i]=""

    def handle_data(self,data):
        before=len(self.parts)
        super().handle_data(data)
        # Join the native visible-text scanner to this exact HTML text node.
        # A caption must not also become an independent printed address.
        if len(self.parts)>before:
            self.text_nodes[self.getpos()]=before

    def handle_decl(self,decl):
        self.declarations.append((decl.lower(),self.getpos()))

    def handle_comment(self,text):
        if re.match(r"(?i)^\s*This is an automatically generated file\b",text):
            self.generator=self.getpos()

    def generated_bookmarks(self):
        if len(self.declarations)!=1 or not self.generator:
            return False
        decl,pos=self.declarations[0]
        first=next((t.pos for t in self.tags if t.tag in ("body","a","dl","dt")),None)
        return bool(first and decl=="doctype netscape-bookmark-file-1" and max(self.generator,pos)<first)


# Candidate positions come from the authenticated bytes, before any template,
# publication or annual eligibility decision. Never take their Cartesian product.
_TOKENS=re.compile(rb"(?i)(?:[a-z][a-z0-9+.-]*:)?//[^\s<>\"']+|"
                   rb"[a-z0-9_.@-]+(?::[0-9]+)?(?:[/#?][^\s<>\"']*)?")
_YEAR_MARK=re.compile(rb"(?<!\d)(?:19|20)\d\d(?!\d)")


def observations(raw):
    """Positions are zero-based byte offsets. A mention is not a dated record."""
    from ..core import host
    names,years={},{}
    for mark in _YEAR_MARK.finditer(raw):
        years.setdefault(int(mark[0]),[]).append(mark.start())
    for m in _TOKENS.finditer(raw):
        token=m[0]
        if b"." not in token:
            continue
        start=m.start()
        if re.match(rb"(?i)(?:[a-z][a-z0-9+.-]*:)?//",token):
            scheme,tail=token.split(b"//",1)
            authority=re.split(rb"[/#?]",tail,1)[0]
            bare=authority.rsplit(b"@",1)[-1]
            name=bare.split(b":",1)[0]
            start+=len(scheme)+2+len(authority)-len(bare)
            kind="address" if scheme.lower() in (b"http:",b"https:",b"") else "other"
        else:
            # A scheme-less address still has one authority. Names embedded
            # in its path, query, fragment or user part are not new hosts.
            authority=re.split(rb"[/#?]",token,1)[0]
            bare=authority.rsplit(b"@",1)[-1]
            name=bare.split(b":",1)[0]
            start+=len(authority)-len(bare)
            kind="mail" if b"@" in authority else "printed" if re.match(rb"(?i)www\d*\.",name) else "name"
        try:
            name=host(name.removesuffix(b".").decode("ascii"),candidate=False)
        except (ValueError,UnicodeError):
            continue
        names.setdefault(name,[]).append((start,kind))
    return names,years


def content(raw,*,version=11):
    try:
        text = raw.decode("utf8")
    except UnicodeDecodeError:
        text = raw.decode("latin1")
    page = _Original(text.encode(),version=version)
    page.sha256 = hashlib.sha256(raw).hexdigest()
    return text,page


def dated_section(url,page,title,*,scoped=False,version=3):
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
            hostname=_website(link,label,host,edition.year,version=version)
            if version>=4:
                end=min(tag.text_end,page.tags[link.end].text_start) if link.end<len(page.tags) else tag.text_end
                if _MOVED.search(_norm(" ".join(page.parts[link.text_end:end]))):
                    continue
            if (not hostname or hostname in domains or version<6 and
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
        return _scoped_rule(url,page,title,[("daily/ul/li/"+p+"a",v) for p,v in zip(typed,items)],days,version)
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


def bookmark_list(url,page,title,*,scoped=False,version=3):
    """Use the publisher's per-item ADD_DATE, never the export time or folder date."""
    from datetime import timezone,timedelta
    host=urlsplit(url).hostname.removeprefix("www.")
    items=[]
    seen=set()
    anchors=page.find("a")
    batches=Counter(a.attrs.get("add_date") for a in anchors)
    collections=iter(page.find("dl"))
    group=next(collections,None)
    notices=_bookmark_moves(page) if version>=6 else set()
    # Migrated browser files sometimes retain a 1990s ADD_DATE after an
    # address was edited much later. Check the anchor's own chronology.
    def era(tag,name):
        value=tag.attrs.get(name) or ""
        if value in ("","0"):
            return 0
        return (datetime.fromtimestamp(int(value),timezone.utc).year
                if re.fullmatch(r"\d{8,10}",value) else -1)
    newer=not scoped and any(era(a,k)>2001 for a in anchors for k in ("last_modified","last_visit","add_date"))
    records=iter(page.find("dt"))
    candidate=next(records,None)
    parent=None
    for anchor in anchors:
        if anchor.start in notices:
            continue
        if version>=12:
            while candidate and candidate.start<anchor.start:
                parent=candidate
                candidate=next(records,None)
            if not parent or parent.end<=anchor.start:
                continue
        else:
            if anchor.start==0 or page.tags[anchor.start-1].tag!="dt":
                continue
            parent=page.tags[anchor.start-1]
        if version>=4:
            while group and group.end<=anchor.start:
                group=next(collections,None)
            if not group or group.start>=parent.start:
                continue
        if version<12 and _norm("".join(page.parts[parent.text_start:anchor.text_start])):
            continue
        raw=anchor.attrs.get("add_date") or ""
        href=anchor.attrs.get("href") or ""
        label=page.text(anchor)
        if not re.fullmatch(r"\d{9,10}",raw) or not href.lower().startswith(("http://","https://")):
            continue
        if version<6 and (not 2<=len(label)<=160 or not re.search(r"[^\W\d_]{2}",label)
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
            dst=_website(anchor,label,host,year,version=version)
            if not dst or version<12 and (year,dst) in seen or changed>year:
                continue
            item=_entry(page,url,anchor,RECIPE,year,listing=label,edition=stamp.date().isoformat(),
                        entry_location="Named bookmark at "+anchor.at,
                        date_basis=title[:100]+" / ADD_DATE="+raw+" at "+anchor.at+" / "+stamp.isoformat(),
                        last_modified=changed,last_visit=visited)
            if item:
                if version>=4:
                    # A shared timestamp can indicate an import. It documents
                    # a listed edge, never multiple independent discoveries.
                    item["witness"].update(add_seconds=raw,same_second=batches[raw],
                        modified_seconds=anchor.attrs.get("last_modified"),visit_seconds=anchor.attrs.get("last_visit"))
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
        return _scoped_rule(url,page,title,[("dt/a[add_date]",v) for v in items],"Per-bookmark ADD_DATE (UTC)",version)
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
_LIST_V4=re.compile(_LIST_HEADING.pattern+r"|网址|網址|书签|書籤|ブックマーク|ウェブサイト|網頁|网页|資源集"
                    r"|\b(?:annuaires?|signets|marcadores|favoritos|lesezeichen|weblinks|segnalibri)\b")
_TARGET_YEAR=re.compile(r"(?<!\d)(?:199[6-9]|20[0-3]\d)(?!\d)")
_REWRITE=re.compile(r"(?i)(?:^|/)(?:redir(?:ect)?|click(?:thru)?|tracking|out|goto)(?:[./?]|$)|"
                    r"[?&](?:url|redirect|dest(?:ination)?|next|target|goto)=|https?(?:%3a|:)(?:%2f|/){2}")
_ASSET=re.compile(r"(?i)\.(?:pdf|rtf|docx?|xlsx?|zip|gif|png|jpe?g|svg|mp[34]|exe|gz|txt|avi|wav|css|js)$")


def _bookmark_moves(page):
    """A DT's trailing note (including its DD) belongs to that bookmark only."""
    stop=len(page.parts)
    moved=set()
    for tag in reversed(page.tags):
        if tag.tag in {"dt","dl","hr"} or tag.tag in _HEADINGS:
            stop=tag.text_start
        elif tag.tag=="a":
            if _MOVED.search(_norm(" ".join(page.parts[tag.text_end:stop]))):
                moved.add(tag.start)
            stop=tag.text_start
    return moved


def _listed_host(link,label,year,*,version=6):
    """The exact navigational address is the evidence, including on shared hosts.

    Only the normalized hostname is an annual key. The literal reference and
    position still have to match an accepted native observation on this input.
    """
    href=link.attrs.get("href") or ""
    if (not label or not href.lower().startswith(("http://","https://"))
            or re.search(r"[\s<>\\]",href)
            or set(link.attrs).intersection(("onclick","download","hidden","private"))
            or _MOVED.search(label)):
        return None
    try:
        host=url_host(href)
        target=urlsplit(href)
        if target.username is not None or target.password is not None:
            return None
        # An explicit second address is not a license to normalize a
        # replacement into a historical listing for either hostname.
        if version>=11 and re.fullmatch(r"(?i)www\.[^\s]+",label):
            from ..source_text import query_url
            if not query_url(dict(raw_reference=label,hostname=host)):
                return None
        elif re.fullmatch(r"(?i)https?://[^\s]+",label):
            if url_host(label)!=host:
                return None
        elif any(int(y)>year for y in _TARGET_YEAR.findall(_chronology(label))):
            return None
        if re.search(r"(?i)[?&](?:url|redirect|dest(?:ination)?|next|target|goto)=(?:https?%3a|https?:|//)",href):
            return None
        # Retain the separate per-entry delegation audit for legacy ccTLDs.
        if len(host.rsplit(".",1)[-1])!=2 and predates_delegation(host,year):
            return None
        return host
    except (ValueError,UnicodeError):
        return None


def _chronology(text):
    """Remove only a named topic. Leave isolated years and all date claims intact."""
    return re.sub(r"(?i)\byear\s*2000\s+(?:problem|compliance|bug)\b","",text)


def _website(link,label,site,year,*,version=3):
    """Retain literal navigational addresses, including interior web pages."""
    if version>=6:
        return _listed_host(link,label,year,version=version)
    href=link.attrs.get("href") or ""
    if (not href.lower().startswith(("https://","http://")) or not 2<=len(label)<=160
        or not re.search(r"[^\W\d_]{2}",label) or NAV.fullmatch(label)
        or label.casefold().startswith(("http:","https:","www."))
        or set(link.attrs).intersection(("onclick","download","hidden","private"))
        or "sponsored" in (link.attrs.get("rel") or "").lower().split()
        or BLOCK.search(label if version>=4 else label+" "+href)
        or version>=4 and _MOVED.search(label) or any(int(y)>year for y in _TARGET_YEAR.findall(label))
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


def _contact(t):
    return t.tag=="a" and re.fullmatch(r"(?i)mailto:[^@\s?]+@[^@\s?]+",t.attrs.get("href") or "")


def _publication(url,page,title,shapes,version):
    """Describe a specific, dated publication, never a whole origin or suffix.

    Call only for an original already containing dated website entries. Named
    responsibility is useful for these directories, but no byline, search
    result or host name qualifies an ordinary prose link on its own.
    """
    masthead=next((h for h in page.tags if h.tag in ("h1","h2","title") and page.text(h)==title),None)
    heading=next((h for h in page.tags if h.tag in ("h1","h2") and
                  (DIRECTORY.search(page.text(h)) or _LIST_V4.search(page.text(h))
                   or version>=6 and "dt/a[add_date]" in shapes and page.generated
                   and h.tag=="h1" and title.casefold()==page.text(h).casefold())),None)
    issuer=None
    local_end=-1
    def signatures():
        for t in page.tags:
            yield t,None
        yield from page.signatures
    for t,signature in signatures():
        if version>=12:
            if signature is None and (t.tag in _RECORDS or t.tag in {"article","section","a"}):
                local_end=max(local_end,t.end)
            if signature is None and t.start<local_end:
                continue  # A byline on a listed item is not the page's publisher.
        name=(t.attrs.get("name") or "").lower()
        if t.tag=="meta" and name in {"publisher","dc.publisher","dc.creator","author"}:
            value=_norm(t.attrs.get("content") or "")
        elif (t.tag in ("p","address","small","div") and t.text_end-t.text_start<=8 or
              version>=12 and t.tag not in ("title","body","html") and 0<t.text_end-t.text_start<=180):
            byline=re.fullmatch(r"(?i)(?:(?:edited|compiled|maintained|published|curated|created) by|"
                                r"(?:editor|publisher|maintainer|author)\s*:)\s*(.{2,160})",signature or page.text(t))
            if not byline:
                continue
            value=byline[1]
        else:
            continue
        if (1 if version>=12 else 2)<=len(value)<=160 and re.search(r"[^\W\d_]",value):
            issuer=dict(name=value,at=t.at,field=name if t.tag=="meta" else t.tag)
            break
    def distinctive(label):
        text=DIRECTORY.sub(" ",_LIST_V4.sub(" ",label.casefold()))
        return set(re.findall(r"[^\W\d_]{2,}",text))-{
            "the","and","of","for","my","our","other","useful","new","web","internet","directory","list"}
    if version>=5 and not issuer:
        # A dated publication footer carries the location of a contact, not
        # the personal address. A contact in an ordinary entry is unrelated.
        if page.publication_contact:
            issuer=dict(field="publication_contact",at=page.publication_contact)
        elif masthead and re.search(r"(?i)\b\w{2,}['’]s\b",title):
            issuer=dict(field="named_masthead",at=masthead.at)
    basis=None
    kind="dated_site_directory"
    if "dt/a[add_date]" in shapes:
        kind="native_bookmark_export"
        if issuer:
            basis="attributed_native_bookmarks"
        elif (page.generated and heading and heading.tag=="h1" and masthead and masthead.tag=="title"
              and title.casefold()==page.text(heading).casefold() and distinctive(title)):
            # The native export names its collection twice. Its generated
            # schema and the retained DT/A record establish a dated link
            # graph edge, not a target capture or a claim of continuous use.
            basis="named_native_bookmark_graph"
        elif (version>=12 and page.generated and masthead and distinctive(title)
              and all(page.text(h).casefold()==title.casefold() for h in page.find("h1"))):
            basis="named_native_bookmark_graph"
    elif all(s.startswith("daily/") for s in shapes):
        # The publication month and per-entry calendar have been matched.
        kind="daily_website_index"
        basis="daily_edition_masthead"
    elif issuer:
        basis="attributed_directory"
    elif heading and masthead and masthead.tag=="title":
        # Two published masthead fields identify the same named series.
        # Generic repetitions such as "Links" / "My Links" convey no identity.
        if distinctive(title) & distinctive(page.text(heading)):
            basis="named_directory_masthead"
    if (version>=9 and not basis and kind=="dated_site_directory" and masthead
            and distinctive(title) and (DIRECTORY.search(title) or _LIST_V4.search(title))
            and (version>=10 or any(s in {"li","dt","dd","td","tr"} for s in shapes))):
        # The published name of this dated directory and its actual list
        # identify the work. Repeating the name in a second field adds nothing.
        basis="named_dated_directory"
    if (version>=11 and not basis and kind=="dated_site_directory" and masthead
            and _edition_year(title,version) in YEARS and distinctive(title)-{"edition","issue"}):
        basis="named_edition"
    if (version>=12 and not basis and kind=="dated_site_directory" and masthead
            and page.masthead_date and distinctive(title)-{"edition","issue"}):
        # The retained original already identifies the named work and dates
        # its actual link records. No repeated caption or fixed genre name.
        basis="named_dated_publication"
    at=masthead.at if masthead else None
    if (version>=12 and page.issue_line and not masthead
            and distinctive(page.issue_line[0])-{"edition","issue"}):
        title,at=page.issue_line
        basis=basis or "named_edition"
    return dict(host=urlsplit(url).hostname,document=title[:180],kind=kind,
                at=at,issuer=issuer,basis=basis,
                heading=dict(text=page.text(heading)[:180],at=heading.at) if heading else None,
                scope="listed website at exact position and cited edition only")


def _scoped_rule(url,page,title,choices,date_basis,version):
    if not choices:
        return None,[]
    items=[v for k,v in choices]
    years=sorted({v["year"] for v in items})
    # Keep the count fields readable by the existing pretest. Both subsets
    # come from this document and never qualify a template for other pages.
    counts=Counter(k for k,v in choices)
    split=sum(n//2 for n in counts.values())
    if version>=4:
        publication=_publication(url,page,title,counts,version)
        for entry in items:
            entry["witness"]["publication"]=publication
    rule=dict(recipe=RECIPE,source=url,sha256=page.sha256,title=title[:180],
              edition=years[0],date_basis=date_basis,shapes=sorted(counts),
              selectors=fingerprint(items),train=len(items)-split,holdout=split,
              structure_version=version,validation="single_document_native_replay")
    if version>=4:
        rule["publication"]=publication
    if len(years)>1 or "dt/a[add_date]" in counts:
        rule["years"]=years
    return rule,items


def _edition_year(text,version=VERSION):
    """Only an edition of this directory, never the year of a linked subject."""
    years=re.findall(r"(?<!\d)(?:19|20)\d\d(?!\d)",text)
    if len(years)!=1 or version<10 and not (DIRECTORY.search(text) or _LIST_V4.search(text)):
        return None
    # Keep the printed precision. A title is allowed to name either a whole
    # edition or the edition of the current heading only.
    year=years[0]
    before,after=text.split(year)
    if version>=11 and re.search(
            r"(?i)\b(?:about|retrospective|revisiting|review of|history of|links? to|refers? to)\b|回顾|回顧|回忆|回憶",text):
        return None
    if (re.search(r"(?i)\b(?:about|for|to|of|from|since|through|until|reviews?)\s+(?:the\s+)?$",before)
            or re.search(r"\d\s*[-–—/]\s*$",before) or re.match(r"\s*[-–—/]\s*\d",after)):
        return None
    if version>=11 and (re.fullmatch(r"(?i)\s*(?:edition|issue)[\s.)]*",after) or
            re.match(r"^\s*年\s*(?:版|第\s*[0-9一二三四五六七八九十百零〇两兩]+\s*期)",after)):
        return int(year)
    if (version>=12 and re.search(r"(?i)\bvol(?:ume)?\.?\s*\d+[, ]+\s*(?:no\.?|issue)\s*\d+\s*\($",before)
            and after.strip()==")"):
        return int(year)
    if (re.fullmatch(r"(?i)\s*(?:edition|issue)[\s.)]*",after) and
            any(m.end()==len(before.rstrip(" (·:—–-,")) for p in (DIRECTORY,_LIST_V4)
                for m in p.finditer(before)) or
            not after.strip(" .)") and re.search(r"(?i)\b(?:edition|issue)\s*[:-]?\s*$",before)
            or re.match(r"^\s*年\s*(?:版|第\s*\d+\s*期)",after)
            or not before.strip() and re.match(r"(?i)^\s+(?:edition|issue)\b",after)):
        return int(year)


def _footer_date(page,parts):
    """A publisher's dated closing notice is outside the last listing and its section."""
    last=max((t.start for t in page.tags if t.tag in _RECORDS|_HEADINGS),default=-1)
    seen=set()
    for block in page.tags[last+1:]:
        if block.tag not in ("p","address"):
            continue
        notice=_norm(" ".join(parts[block.text_start:block.text_end]))
        if (not re.search(r"(?i)©|\(c\)|\bcopyright\b|\b(?:edited|compiled|maintained|published) by\b",notice)
                or re.search(r"(?i)\b(?:this |the )?(?:entry|item|section|listing|chapter) (?:only|was|last)\b",notice)):
            continue
        if any(p.end>block.start and p.tag in _RECORDS|{"article","section","a"}
               for p in page.tags[:block.start]):
            continue
        for tag in page.within(block):
            if tag.text_end<=tag.text_start or tag.tag=="a":
                continue
            value=_norm(" ".join(parts[tag.text_start:tag.text_end]))
            if not _STAMP_V4.match(value) or page.find("a",tag):
                continue
            first=next(i for i in range(tag.text_start,tag.text_end) if parts[i].strip())
            parsed=stamp(value,scoped=True,version=7)
            if first not in seen and parsed and consistent_edition(notice,*parsed):
                seen.add(first)
                yield block.start,(parsed[0],parsed[1],"page footer at "+tag.at)


# A specific statement about the role or validity of this reference.
# No positive vocabulary is required. A site named Example is still a site.
_DENIAL=re.compile(r"(?i)\b(?:not (?:a |the )?(?:web\s*site|url)|"
                   r"no longer (?:online|active)|formerly at|old (?:address|url)|"
                   r"never (?:active|online)|(?:example|illustration)s? only|"
                   r"(?:fictional|hypothetical|dummy) (?:web\s*site|url|address)|"
                   r"in a discussion of|this article references)\b|"
                   r"^\s*(?:citation|example (?:url|address)|url example)\s*[:：]|"
                   r"已迁址|旧址|舊址|已關閉|已关闭|非网站|仅(?:为|作)示例")


def _printed(page,text,observed):
    """Use the worker's own text positions. A raw mention alone cannot supply a date."""
    from ..extract import References
    from ..source_text import query_url
    names,years=observed
    # This is a fast path over an authenticated index, not an assertion that
    # a matching host and year belong together. Entities can hide either one.
    if "&" not in text and (not names or not any(int(y) in YEARS for y in years)):
        return {}
    if not any(re.search(r"(?i)https?://|www\.|&",part) for part in page.parts):
        return {}
    blocked=set()
    for tag in page.tags:
        # References inserts the block break and the following first text
        # into one visible node with the opening element's source position.
        if tag.text_end>tag.text_start or tag.tag in ("br","hr"):
            page.text_nodes[tag.pos]=tag.text_start
        if tag.tag in ("title","a") or page.version<12 and tag.tag in _HEADINGS:
            blocked.update(range(tag.text_start,tag.text_end))
    refs=References()
    def scan():
        for offset in range(0,len(text),8192):
            refs.feed(text[offset:offset+8192])
            refs.take_visible_text()
            yield from refs.drain_literals()
        refs.close()
        yield from refs.drain_literals()
    result={}
    consumed={}
    for row in scan():
        info=row["extraction"]
        if (info["status"]!="accepted" or row.get("kind") not in ("text_url","literal_www")
                or info["reconstruction"] or not info["text_nodes"]):
            continue
        nodes=[page.text_nodes.get(tuple(n["html_position"])) for n in info["text_nodes"]]
        if any(i is None or i>=len(page.parts) or i in blocked for i in nodes):
            continue
        ref=row["raw_reference"]
        address=query_url(row)
        if not address or not ref:
            continue
        # Scan each original text node forward, including long preformatted
        # lists. Never search from the start again for each successive URL.
        node=nodes[0]
        if len(nodes)==1:
            begin=page.parts[node].find(ref,consumed.get(node,0))
            if begin<0:
                continue
            consumed[node]=begin+len(ref)
        elif ref not in "".join(page.parts[i] for i in nodes):
            continue
        # An accepted, standalone web address is itself the reference,
        # independent of the label language or other addresses on the line.
        before=row["line_context"].partition(ref)[0]
        if re.search(r"(?:[a-z0-9.-]+\.[a-z0-9.-]+(?::\d+)?[/#?]|//|@)[^\s<>]*$",before,re.I):
            continue
        try:
            host=url_host(address)
            parsed=urlsplit(address)
            if (host!=row["hostname"] or parsed.username is not None or parsed.password is not None
                    or re.search(r"(?i)[?&](?:url|redirect|dest(?:ination)?|next|target|goto)=(?:https?%3a|https?:|//)",address)):
                continue
        except (ValueError,UnicodeError):
            continue
        # Negative internal IDs cannot collide with any HTML tag index.
        # Only the actual native selector is serialized.
        pos=row["position"]
        field=SimpleNamespace(tag=row["kind"],start=-1-pos[1],at="visible character "+str(pos[1]),
                              pos=pos,reference=ref,hostname=host)
        result.setdefault(nodes[0],[]).append(field)
    return result


def _issued(value):
    """A publisher's explicit issued field may have year, month or day precision."""
    raw=_norm(value or "")
    if re.fullmatch(r"[0-9]{4}(?:-(?:0[1-9]|1[0-2]))?",raw):
        return int(raw[:4])
    if re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}(?:[Tt ].*)?",raw):
        try:
            return datetime.fromisoformat(raw.replace("Z","+00:00")).year
        except ValueError:
            return None


def _scope_map(page,title,section,version,printed=None):
    """Bind date claims before selecting targets. No dates cross a list item or sibling heading."""
    from ..source_text import URL_RE
    # Use text boundaries, not lines. A one-line document can contain an
    # entire collection. Omitted </li> end tags are common before HTML 4.
    edges={0,len(page.parts)}
    parts=list(page.parts)
    last_target=-1
    for t in page.tags:
        if t.tag in _BLOCKS:
            edges.update((t.text_start,t.text_end))
        if t.tag=="a":
            if (t.attrs.get("href") or "").lower().startswith(("http://","https://")):
                last_target=t.start
            # A listed site's own title is never the publisher's date.
            for i in range(t.text_start,t.text_end):
                parts[i]=""
    by_anchor={}
    subjects={}
    stamps={}
    invalid=set()
    ambiguous=set()
    row_links=Counter()
    opened=set()
    individual=set()
    subjects[None]=[]
    printed=printed or {}
    multiple_h1=version>=11 and len(page.find("h1"))>1
    headings=[]
    ancestors={}
    visible_parts={}
    calendar=None
    day=None
    daily={}
    previous=32
    if version>=12 and (month:=re.fullmatch(r"(?i)new links in ([a-z]+ (?:199[6-9]|200[01]))",title)):
        try:
            calendar=datetime.strptime(month[1],"%B %Y")
        except ValueError:
            pass
    current=None
    record=None
    stack=[]
    regions=[]
    cursor=0
    if version>=12:
        # Empty text nodes on image links still have a native HTML selector.
        edges.add(len(parts)+1)
    edges=sorted(edges)
    for lo,hi in zip(edges,edges[1:]):
        here=[]
        while cursor<len(page.tags) and page.tags[cursor].text_start<hi:
            t=page.tags[cursor]
            cursor+=1
            if calendar and t.tag in _HEADINGS|{"hr","address","article","section","footer"}:
                day=None
            if version>=4:
                while regions and regions[-1].end<=t.start:
                    regions.pop()
                    current=record=None
                    headings.clear()
                if t.tag in ("section","article"):
                    regions.append(t)
                    current=record=None
                    headings.clear()
            if t.tag in _HEADINGS:
                current=t if t.tag!="h1" or multiple_h1 or version>=11 and regions else None
                if version>=11:
                    # A child can inherit the nearest applicable chapter.
                    # An equal/higher heading closes it before its own date.
                    while headings and headings[-1].tag>=t.tag:
                        headings.pop()
                    if current:
                        ancestors[t.start]=tuple(h.start for h in reversed(headings))
                        headings.append(t)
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
        while regions and regions[-1].text_end<=lo:
            regions.pop()
            current=record=None
            headings.clear()
        if record and record.text_end<=lo:
            record=None
        block=stack[-1] if stack else None
        text=_norm(" ".join(parts[lo:hi]))
        if printed:
            count=len(here)
            for i in range(lo,hi):
                for field in printed.get(i,()):
                    here.append(field)
                    visible_parts[field.start]=i
            if len(here)>count:
                # URI paths and parameters cannot supply or contradict a
                # publication date. Strip once for the whole text span.
                text=URL_RE.sub(" ",text)
        # Dates in a row or in an anchor-bearing paragraph are local. A
        # standalone row may be the only item in a publisher's list.
        owner=record or (here[0] if here else None)
        chapter=current or (regions[-1] if regions else None)
        scope=owner or chapter
        key=scope.start if scope else None
        for link in here:
            by_anchor[link.start]=(key,chapter.start if chapter else None)
            row_links[key]+=1
            if version>=12:
                opened.add(None)
                if chapter:
                    opened.add(chapter.start)
                    opened.update(ancestors.get(chapter.start,()))
            if day:
                daily[link.start]=(key,day)
        subjects.setdefault(key,[]).append(_chronology(text) if version>=6 else text)
        if owner and (version<6 and BLOCK.search(text) or version>=4 and _MOVED.search(text)
                      or version>=11 and _DENIAL.search(text)):
            invalid.add(key)
        if not text or (block and block.tag=="title"):
            continue
        if calendar and not owner and DATE.fullmatch(text):
            # A monthly index can supply a day to each following linked
            # record. Its markup and the language of each caption are free.
            try:
                at=datetime.strptime(text,"%B %d, %Y")
                if (at.year,at.month)!=(calendar.year,calendar.month) or at.day>=previous:
                    raise ValueError("inconsistent index calendar")
            except ValueError:
                calendar=day=None
                daily.clear()
            else:
                previous=at.day
                day=(at.year,at.date().isoformat(),"daily heading at document text "+str(lo))
            continue
        if not owner:
            day=None
        if (version>=12 and not owner and key not in opened and not (block and block.tag in _HEADINGS)
                and (edition:=_edition_year(text,version)) is not None
                and (text.startswith(str(edition)) or text.startswith(title+" ") and title
                     or re.match(r"(?i)^(?:edition|issue)\s*[:-]?\s*\d{4}$",text))):
            # An explicit issue line above its contents is a dateline,
            # whether set in bold, a paragraph or ordinary body text.
            if edition not in YEARS:
                invalid.add(key)
            else:
                at=block.at if block else "document text "+str(lo)
                stamps.setdefault(key,[]).append((edition,text,"edition at "+at))
                if key is None:
                    page.masthead_date=True
                    page.issue_line=(text,at)
            continue
        heading=current and page.text(current)
        if not owner and (not current or current is block):
            label=heading or title
            text=re.sub(r"^"+re.escape(label)+r"[\s,:.-]+(?=(?:updated|modified|revised)\b)",
                        "Last ",text,flags=re.I)
        marker=(_STAMP_V4 if version>=4 else STAMP).search(text)
        if not marker:
            continue
        prefix=text[:marker.start()].strip(" ;,.():-–—|")
        precise=bool(re.fullmatch(r"(?i)(?:this |the )?(?:web ?page|page|directory|links? (?:page|list)|bookmark list)(?: was)?",prefix))
        document_date=False
        contact=None
        if version>=5 and not regions and all(_contact(a) for a in here):
            # An explicit page dateline in a layout table is separate from
            # a row-specific date. A heading referring to *all* links may
            # introduce a catalog only before its first listing.
            page_marker=re.fullmatch(r"(?i)(?:this |the )?(?:web ?page|page)(?: was)?",prefix)
            header=(not by_anchor and not prefix and block and block.tag in _HEADINGS and
                    re.match(r"(?i)(?:last updated and )?all links (?:verified|checked|updated)\b",text))
            if not record and not prefix and len(here)==1 and any(
                    t.tag=="address" and t.start>last_target>=0 for t in stack):
                contact=here[0].at
            document_date=(not record or record.tag=="tr" and page_marker) and (page_marker or contact or header)
        if document_date:
            key=None
            owner=None
        elif owner:
            if prefix and not re.fullmatch(r"(?i)(?:this [\w -]{1,36} only|(?:this )?(?:entry|site|listing)(?: was)?)",prefix):
                continue
            if prefix:
                individual.add(key)
        elif precise:
            # "Links list" under a dated chapter refers to this chapter.
            # Only a direct page declaration may reach sibling sections.
            if version<4 or version==4 and re.fullmatch(r"(?i)(?:this |the )?(?:web ?page|page)(?: was)?",prefix):
                key=None
        elif prefix and prefix.casefold() not in (title.casefold(),(heading or "").casefold()):
            continue
        elif version<11 and current and not (DIRECTORY.search(heading) or (_LIST_V4 if version>=4 else _LIST_HEADING).search(heading)
                or section and section[0]<=current.start<section[1] and
                re.fullmatch(r"[A-Z][.)]\s+.{3,115}",heading)):
            continue
        found=stamp(text,scoped=True,version=version)
        if not found:
            invalid.add(key)
            continue
        year,basis=found
        if version>=12 and key is None and chapter is None:
            page.masthead_date=True
        if contact:
            page.publication_contact=contact
        kind="entry" if owner else "section" if key is not None else "page"
        location=(block or scope)
        at=location.tag+" "+location.at if location else "document text "+str(lo)
        stamps.setdefault(key,[]).append((year,basis,kind+" at "+at))
    if version>=12:
        for start,(key,claim) in daily.items():
            if key not in stamps:
                stamps[key]=[claim]
            elif stamps[key][0]!=claim:
                continue
            page.daily[start]=claim[1]
        # A typed issuance date describes its own publication. Ignore nested
        # records, referenced resources and unrelated generic date fields.
        local_end=-1
        for t in page.tags:
            if t.tag in _RECORDS or t.tag in {"article","section","a","footer"} or "itemscope" in t.attrs:
                local_end=max(local_end,t.end)
            if t.tag!="meta" or t.start<local_end:
                continue
            field=(t.attrs.get("name") or t.attrs.get("property") or t.attrs.get("itemprop") or "").lower()
            if field not in {"dc.date.issued","dcterms.issued","article:published_time","datepublished"}:
                continue
            value=t.attrs.get("content") or ""
            year=_issued(value)
            if year not in YEARS:
                invalid.add(None)
                continue
            page.masthead_date=True
            stamps.setdefault(None,[]).append((year,field+"="+value,"edition at "+t.at))
    if version>=8:
        for head in page.tags:
            if head.tag not in _HEADINGS|{"title"} or page.find("a",head):
                continue
            text=page.text(head)
            edition=_edition_year(text,version)
            if edition is None:
                continue
            key=None if head.tag=="title" or head.tag=="h1" and head.start not in ancestors else head.start
            if key is None:
                # A nested article heading or an entry title cannot date siblings.
                if section and version<11 or head.tag=="h1" and len(page.find("h1"))!=1:
                    continue
                if any(t.end>head.start and t.tag in _RECORDS|{"section","article","a"}
                       for t in page.tags[:head.start]):
                    continue
            if edition not in YEARS:
                invalid.add(key)
                continue
            stamps.setdefault(key,[]).append((edition,text,"edition at "+head.at))
    footer=len(page.tags)
    if version>=7:
        for start,claim in _footer_date(page,parts):
            footer=min(start,footer)
            stamps.setdefault(None,[]).append(claim)
    valid={}
    for key,n in row_links.items():
        if (version<12 or key in individual) and n>1 and key in stamps:
            ambiguous.add(key)
    invalid.update(ambiguous)
    for key,claims in stamps.items():
        years={year for year,basis,origin in claims}
        if len(years)!=1:
            invalid.add(key)
            continue
        year=claims[0][0]
        locator=" / ".join(c[1] for c in claims)
        if not consistent_edition(" ".join(subjects.get(key,())),year,locator):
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
        chain=(local,chapter,*ancestors.get(chapter,()),None)
        chosen=next((k for k in chain if k in valid or k in invalid),None)
        after_footer=start>=footer or (start in visible_parts and footer<len(page.tags)
                                        and visible_parts[start]>=page.tags[footer].text_start)
        if after_footer or chosen in invalid or chosen not in valid:
            by_anchor[start]=None
            continue
        year,locator=valid[chosen]
        if any(k!=chosen and k not in valid and not consistent(k,year,locator)
               for k in chain if k is not None):
            by_anchor[start]=None
            continue
        by_anchor[start]=(year,locator)
    return by_anchor


def _scoped_entries(url,page,title,section,version,printed=None):
    mapped=_scope_map(page,title,section,version,printed)
    site=urlsplit(url).hostname.removeprefix("www.")
    seen=set()
    choices=[]
    suspect=False
    # Position-bound structural selection, independent of physical wrapping.
    rows=[]
    for link in page.tags:
        if version>=9:
            while rows and rows[-1].end<=link.start:
                rows.pop()
            if link.tag in _RECORDS|{"td"}:
                rows.append(link)
        if link.tag in _HEADINGS:
            suspect=bool((_MOVED if version>=6 else BLOCK).search(page.text(link)))
        if link.tag!="a" or suspect or not mapped.get(link.start):
            continue
        if section and not section[0]<=link.start<section[1]:
            continue
        year,locator=mapped[link.start]
        label=page.text(link)
        if version>=12 and not label:
            label=next((_norm(img.attrs["alt"]) for img in page.find("img",link)
                        if img.attrs.get("alt")),link.attrs.get("title") or "")
        if version>=11 and _DENIAL.search(label):
            continue
        host=_website(link,label,site,year,version=version)
        if not host or version<12 and (year,host) in seen:
            continue
        literal=version>=10 and label==link.attrs.get("href")
        if rows:
            # Numbering, annotations and a preceding link do not change the
            # target of another exact address in the same dated record.
            parent=rows[-1]
        elif version>=11:
            # The literal navigational address has its own native position.
            # The enclosing markup is not an eligibility condition.
            parent=link
        else:
            i=link.start-1
            while i>=0 and page.tags[i].tag in ("b","i","font","strong","em","span"):
                i-=1
            if i<0:
                continue
            parent=page.tags[i]
            lead=_norm("".join(page.parts[parent.text_start:link.text_start]))
            # A printed address in a website field carries the same evidence
            # in a paragraph as in a list. Ordinary prose is still a mention.
            field=version>=10 and re.fullmatch(
                r"(?i)(?:web\s*site|home\s*page|url|www|网站|網址|网址|網站)\s*[:：]?",lead)
            if not field and not (literal and not lead):
                if lead or parent.tag not in ("li","dt","dd","td","p","br","ul","ol","dl"):
                    continue
        # The printed URL fully identifies the site even if the publisher
        # changes its typography. A nested link remains a different record.
        if any(child.tag=="a" or version<11 and not literal and child.tag not in ("b","i","font","strong","em","span")
               for child in page.tags[link.start+1:link.end]):
            continue
        value=_entry(page,url,link,RECIPE,year,listing=label,edition=page.daily.get(link.start,str(year)),
                     entry_location="Named list item at "+link.at,
                     date_basis=title[:170]+" / "+locator)
        if value:
            seen.add((year,host))
            choices.append(("daily/"+parent.tag if link.start in page.daily else parent.tag,value))
    for fields in (printed or {}).values():
        for item in fields:
            if not mapped.get(item.start):
                continue
            year,locator=mapped[item.start]
            if version<12 and (year,item.hostname) in seen or predates_delegation(item.hostname,year):
                continue
            seen.add((year,item.hostname))
            selector=dict(locator="document",position=item.pos,hostname=item.hostname,reference=item.reference)
            witness=dict(recipe=RECIPE,source_url=url,input_sha256=page.sha256,
                         original_url=item.reference,hostname=item.hostname,reference_kind=item.tag,
                          listing=item.reference,edition=page.daily.get(item.start,str(year)),entry_location=item.at,
                         date_basis=title[:170]+" / "+locator)
            shape="daily/"+item.tag if item.start in page.daily else item.tag
            choices.append((shape,dict(year=year,selector=selector,witness=witness)))
    return _scoped_rule(url,page,title,choices,"Scoped publisher date in each witness",version)


def _section_range(page,first):
    """A named list may continue across its own A, B, C subheadings."""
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
    return first.end,end


def derive(url,raw,*,legacy=False,structure_version=VERSION,observed=None):
    scoped=not legacy and structure_version in range(3,VERSION+1)
    if not raw or len(raw)>(900000 if legacy else 4*2**20) or b"\x00" in raw:
        return None,[]
    text,page = content(raw,version=structure_version if not legacy else 1)
    title = page.title()
    headings = [title]+[page.text(x) for x in page.find("h1")]
    if not title and not legacy and not page.find("title") and len(headings)==2:
        title=headings[1]
    native=scoped and structure_version>=6 and (page.generated_bookmarks() or
              re.match(r"(?i)^\s*<!DOCTYPE\s+NETSCAPE-Bookmark-file-1\s*>",text))
    if scoped and structure_version>=11:
        if native:
            # An export's ADD_DATE is local to its DT/A. Do not turn a
            # folder date or a printed URL in a bookmark into another entry.
            page.generated=page.generated_bookmarks()
            if len(page.declarations)!=1:
                return None,[]
            return bookmark_list(url,page,title,scoped=True,version=structure_version)
        if structure_version==11 and re.fullmatch(r"(?i)new links in [a-z]+ (?:199[6-9]|200[01])",title):
            return dated_section(url,page,title,scoped=True,version=structure_version)
        # Source bytes, the native reference and a locally applicable date
        # decide the entry. No title vocabulary, base path or section count
        # can invalidate an absolute address.
        if observed is None:
            observed=observations(raw)
        elif isinstance(observed,dict):
            observed=observed["hosts"],observed["years"]
        printed=_printed(page,text,observed)
        rule,items=_scoped_entries(url,page,title,None,structure_version,printed)
        if rule and rule["publication"]["basis"]:
            return rule,items
        # A named directory may be one section of an otherwise anonymous
        # file. Its publication authority extends only to that section.
        if not any(DIRECTORY.search(h) or _LIST_V4.search(h) for h in headings):
            sections=[h for h in page.find("h2") if DIRECTORY.search(page.text(h)) or _LIST_V4.search(page.text(h))]
            if len(sections)==1:
                first=sections[0]
                section=_section_range(page,first)
                end=page.tags[section[1]].text_start if section[1]<len(page.tags) else len(page.parts)
                local={k:v for k,v in printed.items() if first.text_end<=k<end}
                return _scoped_entries(url,page,page.text(first),section,structure_version,local)
        return rule,items
    section=None
    def directory_name(h):
        return (DIRECTORY.search(h) and 4<=len(h)<=180 or
                scoped and (_LIST_V4 if structure_version>=4 else _LIST_HEADING).search(h) and 2<=len(h)<=180)
    if not title or not native and not any(directory_name(h) for h in headings):
        # A document title may be an opaque export ID. A precise, visible
        # section title only dates the list within its own heading range.
        candidates=[h for h in page.find("h2") if directory_name(page.text(h))
                    and (scoped and structure_version>=6 or not BLOCK.search(page.text(h)))]
        if scoped and structure_version>=9 and len(candidates)!=1 and not native:
            # An attributed, dated list may have an arbitrary title or no
            # title. The source receipt and the entry positions still bind it.
            rule,items=_scoped_entries(url,page,title,None,structure_version)
            if not rule or not rule["publication"]["basis"]:
                return None,[]
            return rule,items
        if legacy or len(candidates)!=1:
            return None,[]
        first=candidates[0]
        section=_section_range(page,first)
        title=page.text(first)
    bases = [x.attrs["href"] for x in page.find("base") if "href" in x.attrs]
    # A relocated document may name its old URL. Absolute hrefs are independent
    # of that base. Never resolve a relative reference through the old URL.
    if bases and (len(bases)!=1 or not str(bases[0]).startswith(("http://","https://"))
                  or urlsplit(bases[0]).path!=urlsplit(url).path):
        return None,[]
    if scoped and structure_version>=5 and page.generated_bookmarks() and (native or not BLOCK.search(title)):
        # Some editors insert HEAD metadata before the native declaration.
        # Neither a later folder date nor a DOCTYPE in the body is evidence.
        page.generated=True
        return bookmark_list(url,page,title,scoped=True,version=structure_version)
    if (not legacy and (native or not BLOCK.search(title))
            and re.match(r"(?i)^\s*<!DOCTYPE\s+NETSCAPE-Bookmark-file-1\s*>",text)):
        if scoped and structure_version>=5 and len(page.declarations)!=1:
            return None,[]
        page.generated=bool(re.match(r"(?is)^\s*<!DOCTYPE\s+NETSCAPE-Bookmark-file-1\s*>\s*"
                                     r"<!--\s*This is an automatically generated file\b",text))
        return bookmark_list(url,page,title,scoped=scoped,version=structure_version)
    visible = _norm(" ".join(page.parts))
    if ((not scoped or structure_version<6) and any(BLOCK.search(h) for h in headings)
            or (not scoped or structure_version<4) and re.search(
            r"(?i)\b(?:domain (?:is )?for sale|expired domain|page not found|error 404)\b",visible)
            or not scoped and re.search(r"(?i)\bsponsored links\b",visible)):
        return None,[]
    # Other templates need a publisher-level edition or daily heading.
    if re.match(r"(?i)^new links in ",title):
        return dated_section(url,page,title,scoped=scoped,version=structure_version)
    if scoped:
        return _scoped_entries(url,page,title,section,structure_version)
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
# https://www.iana.org/domains/root/db/wiki.html
# https://www.icann.org/resources/pages/newgtlds-history-2023-04-05-en
# https://www.icann.org/en/governance/documents/third-status-report-under-icannus-government-memorandum-of-understanding-03-07-2001-en
# https://www.iana.org/reports/2001/name-report-16aug01.html
# https://www.iana.org/reports/2001/museum-report-30oct01.html
# https://www.iana.org/reports/2001/coop-report-13dec01.html
# https://www.iana.org/reports/2001/aero-report-19dec01.html
# https://www.iana.org/domains/root/db/pro.html
DELEGATION_FLOOR = {"eu":2005,"exchange":2014,"wiki":2014,"pro":2002,
                    "biz":2001,"info":2001,"name":2001,"museum":2001,"coop":2001,"aero":2001}


@lru_cache(maxsize=1)
def _current_suffixes():
    # Historical exceptions are reviewed against dated evidence by _integrity.
    # An unknown or retired label is not proof of post-2001 delegation.
    from ..source_review import DEFAULT_TLDS,DEFAULT_TLDS_SHA256
    raw=DEFAULT_TLDS.read_bytes()
    require(hashlib.sha256(raw).hexdigest()==DEFAULT_TLDS_SHA256,"changed IANA list")
    return frozenset(raw.decode("ascii").lower().splitlines())


def predates_delegation(host,year):
    """A lower bound can disprove an attribution. It cannot supply its year.

    Within the six core years, the first gTLD expansion supplements the
    historical set. Keep ccTLD validity with the authority's terminal review.
    """
    suffix=host.rstrip(".").lower().rsplit(".",1)[-1]
    if type(year) is not int:
        return False
    if suffix in DELEGATION_FLOOR:
        return year<DELEGATION_FLOOR[suffix]
    return (1996<=year<=2001 and len(suffix)>2 and suffix not in ALLOWED
            and suffix in _current_suffixes())


def direct_issue(entry,year):
    """Task IV, V. A qualifying dated listing is itself a witness.

    The source parser establishes publisher, website relation and date scope.
    Reuse the literal item at that position. No independent capture, label
    spelling inference, previous-year membership or scoring inputs belong here.
    Source bytes, receipt and native selector are bound by the edition compiler.
    """
    s,w=entry["selector"],entry["witness"]
    if type(year) is not int or year not in YEARS or entry.get("year",year)!=year or not w.get("date_basis"):
        return "missing_item_year"
    if not (w.get("source_url") and w.get("input_sha256") and w.get("entry_location")
            and s.get("position") and w.get("original_url")==s.get("reference")):
        return "unbound_listing"
    try:
        ref=w["original_url"]
        if w.get("reference_kind")=="literal_www":
            from ..source_text import query_url
            ref=query_url(dict(raw_reference=ref,hostname=w["hostname"]))
        elif w.get("reference_kind")=="text_url":
            from ..source_text import trim_url
            ref=trim_url(ref)
        host=url_host(ref)
    except (ValueError,TypeError,KeyError,AttributeError):
        return "invalid_original_host"
    if host!=s.get("hostname") or host!=w.get("hostname"):
        return "original_hostname_mismatch"
    if predates_delegation(host,year):
        return "predates_tld_delegation"


def matches(url,body,rule):
    current,rows = derive(url,body,legacy="structure_version" not in rule,
                          structure_version=rule.get("structure_version",1))
    require(current and current==rule,"source, date or list structure changed")
    return rows


def qualified_entries(url,raw):
    """Current source-level review for preflight and audit. Still needs native and B/A checks."""
    rule,rows=derive(url,raw)
    if not rule or not rule["publication"]["basis"]:
        return []
    return [r for r in rows if direct_issue(r,r["year"]) is None]
