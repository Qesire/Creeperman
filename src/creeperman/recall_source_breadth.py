"""Detect concentration in real assignments and look beyond known collection IDs."""
from collections import Counter


FAMILIES71 = (
    ('press', '(subject:("Newspapers" OR "College newspapers" OR "Student newspapers" OR "Local history" OR "Community newspapers") OR title:(Gazette OR Tribune OR Herald OR "Daily News" OR "The Times" OR Chronicle OR "Free Press" OR "The Observer" OR "The Journal" OR "The Courier"))'),
    ('serials', '(collection:(magazine_rack OR zines OR newsletters OR periodicals) OR title:(Magazine OR Newsletter OR Fanzine OR Digest OR Quarterly OR Bulletin OR "User Group"))'),
    ('web', '(title:(Internet OR Online OR Digital OR Network OR Software OR Computing OR Macintosh OR Web OR Multimedia OR Telecom) OR subject:("Electronic commerce" OR "Internet marketing" OR "Internet resources" OR "Web sites" OR "Computer networks"))'),
    ('campus', '(title:(Alumni OR Yearbook OR Handbook OR Campus OR "Student Guide" OR "Student Life" OR "Course Catalog" OR "University Calendar") OR subject:("College yearbooks" OR "Student publications" OR "Universities and colleges"))'),
    ('trade', '(title:(Directory OR Guidebook OR "Annual Report" OR "Visitors Guide" OR "Travel Guide" OR "Conference Proceedings" OR "Annual Meeting" OR "Membership List" OR "Trade Show" OR Sourcebook) OR subject:(Directories OR Tourism OR Exhibitions))'),
    ('regional', '(title:(Zeitung OR Wochenblatt OR Nachrichten OR Anzeiger OR Giornale OR Quotidiano OR Diario OR Revista OR Boletin OR Hebdo OR Annuaire OR Magazine) OR subject:("Canadian newspapers" OR "German newspapers" OR "Spanish newspapers" OR "Italian newspapers"))'),
)


def dominant_series(recent):
    """Group by edition count, using only the active consumer's recent tail."""
    counts = Counter(recent)
    size = sum(counts.values())
    if size < 250:
        return None
    name, n = counts.most_common(1)[0]
    return name if n * 4 >= size * 3 else None


def broad_searches():
    # Keep large familiar series on the ordinary schedule. The exploratory
    # lane gets independent terms instead of a filter on past successes.
    other = ' AND NOT collection:(dticarchive OR ericarchive OR eric-microfiche OR arxiv OR pubmedcentral OR ciareadingroom OR biostor)'
    for year in range(2001, 1995, -1):
        for name, expr in FAMILIES71:
            yield f'wide71-{name}{year}', f'year:{year} AND {expr}{other}'


def interleave_series(rows):
    """Visit each series once before its next turn. Preserve order within a series."""
    counts = Counter()
    def occurrence(row):
        key = row[1]
        counts[key] += 1
        return counts[key]
    return sorted(rows, key=occurrence)
