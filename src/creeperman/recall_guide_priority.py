"""Order public archive editions by observed reference yield. No eligibility changes."""
import re

GUIDE74 = re.compile(r'\b(?:manual|guidebook|handbook|catalogue|catalog|guide)\b', re.I)
GUIDE_TOPICS74 = (
    ('guide', 'title:(guide OR guidebook OR handbook OR catalog OR catalogue OR manual)'),
    ('services', 'title:("resource directory" OR "referral directory" OR "community resources" OR "services directory" OR "study abroad" OR "service providers" OR "summer programs" OR "community services")'),
    ('members', 'title:("exhibitor directory" OR "membership directory" OR "buyers guide" OR "business directory" OR "chamber of commerce" OR "visitor guide" OR "supplier directory" OR "festival program")'),
)


def guide_title(title):
    return isinstance(title, str) and bool(GUIDE74.search(title))


def guide_order(rows, docs):
    """Stable partition after ordinary scoring. Carry the unchanged original doc index."""
    return sorted(rows, key=lambda row: not guide_title(docs[row[3]].get('title')))


def guide_page(history, tried, make_url):
    """One targeted search after three other successes, never a burst after a failure."""
    count = 0
    for name, _, state, *_ in reversed(history):
        if (name or '').startswith('guide74-'):
            break
        if state == 'ok':
            count += 1
            if count == 3:
                break
    if count < 3:
        return None
    for year in (2000, 2001, 1999, 1998, 1997, 1996):
        for name, term in GUIDE_TOPICS74:
            query = f'year:{year} AND {term}'
            link = make_url(query)
            if link not in tried:
                return f'guide74-{name}{year}', link
    return None
