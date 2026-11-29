# ISC Survey Hostname Reference Collection

## Scope

This folder preserves the hostname lists submitted from the Network Wizards /
Internet Software Consortium (ISC) Internet Domain Survey for separate review.
They are **not included** in `merged260905` annual master files, the official
Equivalent-English increment, or the official score for this submission.

Files:

- `1996-ISC.txt`: 7,574,715 normalized hostnames.
- `1997-ISC.txt`: 10,512,412 normalized hostnames.

## Source and retrieval route

The underlying artifacts are historical Network Wizards DNS-survey host lists.
The original files were published under `nw.com/zone/`, using edition labels
such as `9607` (July 1996), `9701` (January 1997), and `9707` (July 1997).
The submitted retrieval route uses Internet Archive Wayback Machine captures of
the original `nw.com` files and, where supplied, the survey author's retained
mirror at `3waylabs.com/zone/`.

Example archived source:

https://web.archive.org/web/19961112172542id_/http://nw.com/zone/9607.hosts/uk.gz

The edition code in the source filename provides the observation year. However,
these DNS-survey lists establish that a hostname was observed by a DNS survey;
they do not by themselves establish that the hostname served web content.

## Use in this merge

The official annual merge includes only the submission's `additions/` and
`hostnames/` records with the report's accepted web-content evidence. The ISC
files remain here as a traceable reference collection for any future rule or
evidence review.
