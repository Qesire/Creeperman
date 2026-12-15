"""Bounded, reproducible public catalogue expansion for the active periodical reader."""
from __future__ import annotations
import hashlib
import json
from urllib.parse import urlencode

from .recall_catalog import expand

# Public full text metadata only. Names found inside pages never enter the fetch plan.
TOPICS = {
    "standardslinks": 'collection:(nistspecialpublications OR usda-agriculturalmarketingservice OR '
                      'australian-statistics) AND year:[1999 TO 2001]',
    "magazinecollections": 'collection:(newsmagazinesmisc OR zetamagazine OR cdinteractief OR '
                           'enigmaamigarun OR cmj OR mix-magazine OR macbooks OR cuamiga-magazine '
                           'OR computergamingworld OR amiga-computing-magazine OR macuser OR practicalinternet)',
    "internetbibliographies": 'collection:ericarchive AND title:("Internet" OR "World Wide Web" OR '
                              '"Web-Based" OR "Online Learning" OR "Web Page") AND year:[1999 TO 2001]',
    "technicalbibliographies": 'title:("Annotated Internet" OR "Useful Websites" OR "Useful Web Sites" OR '
                                '"Online Sources" OR "Webliography" OR "Internet Resources for" OR '
                                '"Selected Internet" OR "Internet Links" OR "Web Sites for" OR "Cyberguide")',
    "institutereports": 'collection:(usdanationalagriculturallibrary OR albertagovernmentpublications) '
                        'AND title:("Annual Report" OR "Internet" OR "Resources" OR "Technology" OR '
                        '"Newsletter" OR "Information System") AND year:[1999 TO 2001]',
    "publicbulletins": 'title:("Internet Bulletin" OR "Internet Update" OR "Online Newsletter" OR '
                       '"Internet Training" OR "Online Guide" OR "Web Guide" OR "Internet Access" OR '
                       '"Information Highway" OR "Internet Service Providers" OR "Online Services")',
    "guides": 'title:("Internet Yellow Pages" OR "Internet Directory" OR "Internet Address" OR '
              '"World Wide Web" OR "Internet Guide" OR "Web Directory" OR "Internet Sites" OR '
              '"Best Web Sites" OR "Guia da Internet" OR "Internet Magazine" OR "Web Guide" OR '
              '"Net Guide" OR "Internet Handbuch" OR "Internet für" OR "Internet pratique" OR '
              '"Internet News" OR "Internet World" OR "Webmaster" OR "Web Design" OR "Web Developer")',
    "trade": 'title:("Computer Shopper" OR "Boardwatch" OR "PC Format" OR "PC Pilot" OR '
             '"Computer Reseller" OR "Computer Retail" OR "Macworld" OR "Personal Computing" OR '
             '"Network Magazine" OR "Information Week" OR "InfoWorld" OR "IT Week" OR "JavaWorld" OR '
             '"PC Expert" OR "PC Actual" OR "PC Plus" OR "PC Magazine" OR "MicroTimes" OR '
             '"Internet Business" OR "Web Techniques" OR "Web Review" OR "Network Computing")',
    "international": 'title:("Amiga" OR "Acorn User" OR "MacLife" OR "Mac Mania" OR "Chip Magazin" '
                     'OR "Computer Bild" OR "Microcomputer" OR "PC Action" OR "PC Open" OR "MacFormat" '
                     'OR "PC World" OR "Informatica" OR "Informatique" OR "Cybernet" OR "Micro Hobby" '
                     'OR "Zeta" OR "Micom Basic" OR "Mac Fan" OR "DOS/V" OR "PC Press")',
    "entertainment": 'title:("GameFan" OR "Dreamcast" OR "PC Power" OR "GameStar" OR "PC Zone" OR '
                     '"Game Informer" OR "Gamer" OR "PlayStation" OR "Computer Games" OR "Game Boy" OR '
                     '"Nintendo Power" OR "Videogames" OR "Game Developer" OR "PC Gaming" OR "PC Player" '
                     'OR "GamePro" OR "PC Jeux" OR "Consoles" OR "PC Powerplay" OR "Games Magazine")',
    "musicpress": 'title:("Billboard" OR "Radio & Records" OR "Radio World" OR "Radio Times" OR '
                  '"Keyboard Magazine" OR "Electronic Musician" OR "Guitar World" OR "Guitar Player" OR '
                  '"Mix Magazine" OR "Studio Sound" OR "CD Review" OR "Audio Video" OR "Sound On Sound" '
                  'OR "New Music" OR "Music Week" OR "Rolling Stone" OR "Spin Magazine")',
    "electronics": 'title:("Electronics Now" OR "Popular Electronics" OR "Nuts and Volts" OR '
                   '"Electronics Today" OR "Elektor" OR "Circuit Cellar" OR "Electronic Design" '
                   'OR "Popular Science" OR "Popular Mechanics" OR "New Scientist" OR "QST Magazine" '
                   'OR "Radio Amateur" OR "Amateur Radio" OR "CQ Magazine" OR "Ham Radio" '
                   'OR "Mobile Computing" OR "Digital Imaging" OR "Digital Photography")',
    "print": 'collection:magazine_rack AND (language:eng OR language:English) AND '
             'title:("Business" OR "Advertising" OR "Industry" OR "Marketing" OR "Design" OR '
             '"Commercial" OR "Trade" OR "Journal" OR "Directory" OR "Guide" OR "Shopper" OR "Catalog")',
    "hobbies": 'collection:magazine_rack AND title:("Guitar" OR "Home Theater" OR "Sound" OR '
               '"Cinema" OR "Film" OR "Video" OR "Photography" OR "Camera" OR "Music" OR "Technology" '
               'OR "Electronic" OR "Modelling" OR "Railroad" OR "Car Audio" OR "Radio")',
    "usenet": 'title:("Linux" OR "UNIX" OR "Free Software" OR "Open Source" OR "Perl Journal" OR '
              '"Developer" OR "Programmer" OR "Software Development" OR "Java Magazine" OR '
              '"Software Magazine" OR "Windows" OR "Macintosh" OR "Palm Pilot" OR "Dr. Dobb")',
    "directory": '(subject:("Internet addresses" OR "Web sites" OR "Internet directories" OR '
                 '"Online services" OR "World Wide Web" OR "Internet resources") OR '
                 'title:("Internet resources" OR "Internet catalog" OR "Web links" OR "Netguide" '
                 'OR "Site Guide" OR "Resource Directory" OR "Online Guide" OR "Hot Sites"))',
    "networkpress": 'title:("Internet Underground" OR "Internet Advisor" OR "The Net" OR "Net User" '
                    'OR "Internet Today" OR "Internet Monthly" OR "Internet Life" OR "Net Magazine" '
                    'OR "Internet Explorer" OR "Internet Shopper" OR "Internet.au" OR "Net Surfer" '
                    'OR "NetNews" OR "Internet Guide" OR "Surfing the Internet" OR "Web Pages" '
                    'OR "Internet Yellow" OR "Cyberguide" OR "Web Site" OR "Web Sites" OR "Web Pages")',
    "computingpress": 'collection:magazine_rack AND title:("PC" OR "Mac" OR "Computing" OR '
                      '"Internet" OR "Online" OR "Computer" OR "Multimedia" OR "Network" OR "Digital") '
                      'AND year:[1999 TO 2001]',
    "computingearly": 'collection:magazine_rack AND title:("PC" OR "Mac" OR "Computing" OR '
                      '"Internet" OR "Online" OR "Computer" OR "Multimedia" OR "Network" OR "Digital") '
                      'AND year:[1996 TO 1998]',
    "tradepress": 'title:("Audio Engineering" OR "MCV" OR "Mix Magazine" OR "Pro Sound" OR '
                  '"Music Technology" OR "Sound and Vision" OR "Sound On Sound" OR "Broadcasting" '
                  'OR "Home Recording" OR "Broadcast Engineering" OR "Radio Ink" OR "Radio Guide" '
                  'OR "Music Connection" OR "Computer Music" OR "Electronic Gaming Monthly" OR '
                  '"New Media" OR "Adweek" OR "Computer Arts" OR "Digital Video" OR "Mac Design")',
    "addresses": 'title:("Weblinks" OR "Weblinks Directory" OR "Cyberspace" OR "Virtual Library" '
                 'OR "Net Directory" OR "Internet Handbook" OR "Internet Resources" OR "Shopping Online" '
                 'OR "World Wide Web Sites" OR "On the Web" OR "The Web" OR "Internet for" OR '
                 '"Internet Starter" OR "Internet in" OR "Internet access" OR "Web Addresses" OR '
                 '"Internet Services" OR "World Wide Web resources" OR "Online Resources")',
    "businesslists": '(title:("Buyers Guide" OR "Buyer s Guide" OR "Buyers\' Guide" OR "Trade Directory" '
                     'OR "Directory of" OR "Business Directory" OR "Membership Directory" OR '
                     '"Resource Guide" OR "Yellow Pages" OR "Exhibitor" OR "Exhibitors") '
                     'AND (language:eng OR language:English)) AND year:[1999 TO 2001]',
    "regionalpress": 'title:("Internet Magazin" OR "Internet Actuel" OR "Magazyn Internet" OR '
                     '"Internet Pratico" OR "Web Guia" OR "PC Guia" OR "PC Hoje" OR "Internet Brasil" '
                     'OR "Revista Internet" OR "PC Professionell" OR "PC Direkt" OR "Computer Idee" '
                     'OR "PC Magazine France" OR "Computer Hoy" OR "PC Format" OR "PC Welt" OR '
                     '"Internet Tipp" OR "PC Pro" OR "Micro Hebdo" OR "PC Mania" OR "PC Master" '
                     'OR "PC Games" OR "Computer Gaming" OR "Internet Kullanici" OR "Net Aktuell")',
    "consumerpress": 'collection:magazine_rack AND year:[2000 TO 2001] AND '
                     'title:("Review" OR "World" OR "Action" OR "Monthly" OR "Sports" OR "Auto" '
                     'OR "Wired" OR "Travel" OR "Outdoors" OR "Motorsport" OR "Economist" OR '
                     '"News" OR "Popular" OR "Model" OR "Games" OR "Music" OR "Photo")',
    "developerpress": 'title:("MacTech" OR "Mac Home" OR "Apple User" OR "Mac OS" OR "Mac Today" OR '
                      '"Atari Computing" OR "PC Advisor" OR "Amiga Format" OR "Maximum PC" OR '
                      '"Smart Computing" OR "Smartcomputing" OR "Home Computing" OR "Computer Life" '
                      'OR "Windows User" OR "Linux Journal" OR "Linux Magazine" OR "Windows NT" '
                      'OR "Developer Network" OR "OS/2" OR "PC Today" OR "PC User" OR "PC Computing")',
    "ericweb": 'collection:ericarchive AND title:("Internet" OR "World Wide Web" OR "Web Resources" '
               'OR "Web Sites" OR "Web-Based" OR "Online Resources" OR "Digital Libraries")',
    "schoolweb": 'title:("Internet in Education" OR "Online Learning" OR "Online Teaching" OR '
                 '"Technology in Education" OR "Internet for Teachers" OR "Web-Based Instruction" '
                 'OR "Technology Guide" OR "Technology Resources" OR "Library Resources" OR '
                 '"Library Directory" OR "Internet in the Classroom" OR "Digital Library")',
    "publicweb": '(collection:governmentpublications OR collection:governmentdocuments OR '
                 'collection:usgovernmentdocuments OR collection:fedlink OR collection:govdocs) '
                 'AND title:("Online" OR "Resources" OR "Web" OR "Internet" OR "Directory" OR "Links")',
    "publications": 'title:("Resource Directory" OR "Directory of Services" OR "Guide to Resources" OR '
                    '"Guide to Services" OR "Resource Guide" OR "Small Business Guide" OR "Industry Directory" '
                    'OR "Services Directory" OR "Export Directory" OR "Directory of Organizations" OR '
                    '"Reference Guide" OR "Consumer Guide") AND year:[1997 TO 1999]',
    "highereducation": 'title:("College Catalog" OR "University Catalog" OR "Graduate Catalog" OR '
                       '"Undergraduate Catalog" OR "Graduate Bulletin" OR "Course Catalog" OR '
                       '"Undergraduate Bulletin" OR "Student Handbook") AND year:[2000 TO 2001]',
    "usergroups": 'title:("Computer Club" OR "PC Club" OR "User Group" OR "Users Group" OR '
                  '"Macintosh Users" OR "Computer Society" OR "Apple Users" OR "PC Users" OR '
                  '"Computer Users" OR "Internet Newsletter" OR "Linux Users" OR "PC Newsletter")',
    "libnet": 'title:("Library Technology" OR "Library Journal" OR "Library Association" OR '
              '"Library Trends" OR "Internet Librarian" OR "Network News" OR "EDUCAUSE" OR '
              '"Distance Education" OR "Research Libraries" OR "Library Bulletin" OR "Library News" OR '
              '"Electronic Resources" OR "Online Databases" OR "Online Information")',
    "newmedia": 'title:("Webmaster" OR "Web Designer" OR "Web Developer" OR "Web Pages" OR '
                '"Creating Web" OR "HTML" OR "Netscape" OR "JavaScript" OR "Dreamweaver" OR '
                '"FrontPage" OR "Internet Explorer" OR "Web Publishing" OR "Web Programming" OR '
                '"Internet Software" OR "Internet Applications" OR "Programming the Web")',
    "buyers": 'title:("Buyers Guide" OR "Buyers\' Guide" OR "Buyers Directory" OR "Suppliers Directory" '
              'OR "Trading Guide" OR "Trade Show" OR "Trade Fair" OR "Exhibitor Directory" OR "Exhibition Guide" '
              'OR "Industry Guide" OR "Business Guide" OR "Guide to the Internet" OR "Travel Guide")',
    "localpress": 'collection:newspapers AND language:eng AND year:2001 AND '
                  'title:("Daily" OR "Tribune" OR "Times" OR "Chronicle" OR "Journal" OR "Herald")',
    "techpress": 'title:("Maximum Linux" OR "Linux Format" OR "Linux User" OR "Linux World" OR '
                 '"Mac Format" OR "Mac Fan" OR "Mac Secrets" OR "Mac OS X" OR "Macintosh Bible" '
                 'OR "Open Systems" OR "PC Answers" OR "Computing Today" OR "Personal Computer" OR '
                 '"Computer Paper" OR "Mac Home Journal" OR "Net Surfer" OR "Web Review" OR "ISP Guide")',
    "librarylists": 'title:("Directory of Libraries" OR "Library Directory" OR "Libraries Directory" OR "Library Web Sites" OR "Libraries in" OR "Directory of Michigan Libraries" OR "State Library" OR "School Library Media")',
    "schoolsites": 'title:("Directory of Schools" OR "School Directory" OR "Schools Directory" OR "Education Directory" OR "School District Directory" OR "Directory of Colleges" OR "Directory of Universities" OR "Directory of Indian Education" OR "School Web Sites")',
    "statelist": 'collection:(montanastatelibrary OR michigan-state-library OR statelibrarynorthcarolina OR massachusettsliteracy) AND title:("Internet" OR "Online" OR "Electronic" OR "Directory" OR "Resources" OR "Education" OR "Publications" OR "Newsletter")',
    "statereports": 'title:("Guide to State" OR "State Agencies" OR "Agency Directory" OR "State Government Directory" OR "Public Officials" OR "Directory of Associations" OR "Member Directory" OR "Information Resources")',
    "ericlinks": 'collection:ericarchive AND title:("Links" OR "Information Sources" OR "Online Learning" OR "Distance Learning" OR "Internet" OR "Search Engines" OR "Media Centers" OR "Digital Libraries" OR "Teacher Resources" OR "Learning Online") AND year:[1998 TO 2001]',
    "ericapps": 'collection:ericarchive AND title:("Technology Plans" OR "Teaching Resources" OR "Instructional Technology" OR "Virtual Library" OR "Technology Integration" OR "Online Education" OR "Educational Technology" OR "Telecommunications") AND year:[1999 TO 2001]',
    "webguides": 'title:("Internet for" OR "Internet in" OR "Using the Internet" OR "Online Resources" OR "Exploring the Internet" OR "Electronic Sources" OR "Searching the Web" OR "Internet Tools" OR "Internet Sites" OR "Web Search" OR "Internet Directory")',
    "institutional": 'title:("Health Resources" OR "Resource Directory" OR "Resource Manual" OR "Directory of Services" OR "Community Resources" OR "Association Directory" OR "Member Handbook" OR "Sourcebook") AND year:[1999 TO 2001]',
    "smallbusiness": 'title:("Electronic Commerce" OR "Internet Marketing" OR "Online Business" OR "Digital Economy" OR "Internet Service" OR "E-Commerce" OR "Internet Advertising" OR "Internet Commerce")',
    "macmedia": 'collection:(macbooks OR enigmaamigarun OR maclibrary OR macworld OR computermagazinesfrench OR computerworld) AND year:[1999 TO 2001]',
}


def query(topic):
    expression = ("year:[1996 TO 2001] AND mediatype:texts AND NOT collection:inlibrary "
                  "AND NOT collection:printdisabled AND NOT access-restricted-item:true "
                  "AND NOT collection:sim_microfilm AND (" + TOPICS[topic] + ")")
    return "https://archive.org/advancedsearch.php?" + urlencode({
        "q": expression, "fl[]": "identifier,title,date,year,collection,access-restricted-item,is_dark",
        "rows": 2500, "output": "json", "sort[]": "identifier asc"})


def merge_page(topic, raw, receipt, excluded):
    """Accept only the intended search page, using matching bytes and row-level provenance."""
    if receipt["url"] != query(topic) or len(raw) > 9 * 2**20:
        raise ValueError("unexpected search receipt")
    result = json.loads(raw)["response"]
    docs = result["docs"]
    if not isinstance(docs, list) or len(docs) > 2500 or int(result["numFound"]) < len(docs):
        raise ValueError("inconsistent search counts")
    known = set(excluded)
    fresh = list(expand([(raw, receipt)], known))
    sha = hashlib.sha256(raw).hexdigest()
    for identifier, _, meta in fresh:
        doc = docs[meta["doc_index"]]
        if doc["identifier"] != identifier or meta["query_sha256"] != sha:
            raise ValueError("catalogue row mismatch")
    return fresh


def retry_once(events, recovered):
    """The event log is authoritative. A missing OCR or previous recovery cannot loop."""
    tried = {event["id"] for event in events if event.get("recovery")}
    return set(recovered) - tried

