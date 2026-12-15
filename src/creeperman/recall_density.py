"""Adaptive source selection. Density signals never rewrite observations or weights."""
from collections import Counter, defaultdict
import re


def clustered(rows):
    """Mark near-spellings within one OCR edition for a sensitivity diagnostic.

    Common header/footer errors recur in tightly related long names. Real shared
    hosting can also match. Never transfer provenance across strings or years.
    """
    groups=defaultdict(set)
    for row in rows:
        if (row.get("role")!="literal_web_address" or row.get("support_only")
                or not row.get('edition') or not row.get('year')):
            continue
        groups[row['edition'],row['year']].add(row['hostname'])
    out=set()
    for (edition,year),names in groups.items():
        if len(names)<8:
            continue
        parts={}
        count=Counter()
        for h in sorted(names):
            name=re.sub('[.-]', '', re.sub(r'^www\d*\.', '',h.lower()))
            if not 11<=len(name)<=96:
                continue
            parts[h]={name[i:i+3] for i in range(len(name)-2)}
            count.update(parts[h])
        # At most eight pivots per edition, no full pairwise comparison.
        active=set(parts)
        for _ in range(8):
            if len(active)<8 or count.most_common(1)[0][1]<8:
                break
            def rank(h):
                return (sum(count[p] for p in parts[h])/len(parts[h]), h)
            pivot=parts[max(active,key=rank)]
            nearby={h for h in active if 200*len(parts[h]&pivot)>=55*(len(parts[h])+len(pivot))}
            if len(nearby)>=8:
                out.update((year,h) for h in nearby)
            for h in nearby:
                count.subtract(parts[h])
            active.difference_update(nearby)
    return out


def exploration_delay(seconds, usable, failures):
    """Budget the optional archive lane by verified yield and transfer cost."""
    if failures>=2:
        return 300
    seconds=max(0,seconds)
    if usable>=3 and usable>=.10*seconds:
        return 0
    return min(480,max(30,3*seconds))
