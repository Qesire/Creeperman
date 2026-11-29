# Internet Digital Ark: Data Sources and Domain-Discovery Methods

**Compiled:** 2026-10-07 (Asia/Shanghai)  
**Scope:** Reusable source, extraction, validation, automation, and provenance methods documented in the available historical-domain submission materials.  
**Purpose:** Preserve methods and experience only. This document intentionally omits contributor names, individual submissions, personal rankings, and specific discovery-volume statistics. It is not an acceptance decision or a score sheet.

## 1. Evidence classes

The following classes must remain separate throughout discovery, verification, merging, and scoring.

| Class | Meaning | Normal treatment |
|---|---|---|
| Direct annual evidence | An artifact binds an exact hostname to a target year and to a web observation, such as an exact-host CDX capture, a year-scoped crawl URL record, or a documented year-specific web link record. | May enter the corresponding annual master after hostname validation and baseline subtraction. |
| Candidate or discovery evidence | DNS observations, registration dates, e-mail or Usenet mentions, directory names, later graphs, search results, undated URL inventories, and other leads without exact target-year website proof. | Keep in the provenance-linked Candidate-Pool until independently promoted. |
| Probe or negative result | A source was sampled, blocked, duplicated, saturated, incomplete, or otherwise inconclusive. | Retain the result and reason in the source ledger; never interpret a failed request as evidence of absence. |
| Experimental or relaxed proxy | A deliberately weaker proxy, such as repeated DNS presence, later graph membership, or inferred hostname variants. | Keep isolated from the strict annual master and label the uncertainty explicitly. |

The current benchmark counts the identity `(exact hostname, year)`. Bare domains, `www.` hosts, and deeper subdomains are distinct strings; none may be synthesized from another variant.

## 2. Internet Archive CDX and platform-host discovery

The most productive general discovery pattern is to search historical hosting ecosystems rather than repeatedly query isolated domains. Candidate platform families include free-hosting services, ISP personal pages, redirect services, dynamic-DNS providers, university web spaces, and regional hosting systems.

Recommended query pattern:

```text
https://web.archive.org/cdx/search/cdx?url={platform}&matchType=domain&from={year}&to={year}&fl=timestamp,original,statuscode,mimetype,digest&collapse=urlkey
```

Operational rules:

* Query each target year separately. A multi-year collapsed query can hide a later-year observation.
* Use `matchType=domain` for platform-wide discovery and `matchType=host` or a bounded exact-host query for verification.
* Keep the original URL, capture timestamp, HTTP status, MIME type, digest, replay URL, and query parameters.
* Extract the exact hostname from the original URL, lowercase it, remove only a terminal dot, and apply the official hostname grammar.
* Exclude the platform root and public-suffix-only names; do not infer a bare domain or `www.` variant.
* Use a stable user agent, bounded concurrency, exponential backoff, retry logs, checkpoints, and resume keys. A transient timeout, HTTP 429, or HTTP 503 is a retrieval result, not a negative historical finding.
* Prefer one-year requests and stream responses. Large pagination with unstable offsets can duplicate or omit rows.

Platform sweeps should report novelty after exact baseline subtraction, not raw CDX row count. Deep paths and repeated captures are collapsed only after preserving the year dimension.

## 3. Storage-node CDX and alternate archive indexes

Internet Archive storage-node CDX files and alternate archive indexes can contain crawl material absent from the public general index. The reusable workflow is:

1. obtain the public item metadata and file identity;
2. record size, ETag, MD5/SHA1 or SHA-256 where available;
3. stream compressed content sequentially, because mid-file decompression may require the preceding compression window;
4. parse the original URL and capture timestamp;
5. accept only timestamps in the target year and the permitted status/MIME classes;
6. retain the archive line number, original URL, status, digest, replay URL, and extraction code.

For CDXJ, ARC, WARC, and line-oriented URL lists, range downloads are useful when the server supports them. Every range must be checked against `Content-Range`, expected length, ETag, and a cryptographic hash. Byte ranges, member paths, line locations, and shard identifiers should be preserved in the evidence ledger.

The download date, local file mtime, or the date on which a source was processed must never replace the source’s own capture or observation date.

## 4. Early-web link lists, ARC/WARC, and host/link graphs

Historical early-web collections often contain both a fetched source page and its outbound target links. These roles must be retained separately:

* A source-page row may be direct evidence when the collection documentation states that the crawler fetched the source host and the row date is the crawl/observation date.
* A target-link row proves that another page referred to the target name. It does not by itself prove that the target hostname served a website in that year. Keep it in Candidate-Pool or verify the exact target hostname with a year-specific archive capture.
* A later graph, such as a 2004, 2005, 2013, or 2015 host graph, is a useful discovery lead but cannot be silently backdated to 1996–2001.

For each graph or list, record source host, target host, source capture date, target representation, row location, archive member, and the documented meaning of the date field. Do not flatten source and target roles into one list.

## 5. National and institutional web archives

Independent archives are valuable when their records expose a documented crawl timestamp or year field. Useful method families include CDX/CDXJ indexes from national archives, university or research crawl URL lists, national web-domain surveys, institutional host-link datasets, preservation repositories with original capture metadata, and public technical archives with stable item identifiers.

Before extraction, determine whether the source date means capture time, publication time, file-generation time, crawl scope, or merely the date of a later catalog. Only the documented web-observation semantics should bind an annual record. A later catalog date or a dataset release date is not automatically a historical website date.

## 6. Usenet, mailing lists, bug trackers, and dated text

Historical communications can reveal otherwise missing hostnames, but their evidence strength varies. Preferred evidence fields are machine-written or source-native fields with an independently interpretable date, such as an article `Date:` header plus a stable archive item and Message-ID, a mailing-list archive page with a visible message date and stable identifier, a bug-tracker comment with its native timestamp, or a server-generated routing field when the task rule explicitly accepts it.

Sender-supplied addresses, ordinary body mentions, e-mail domains, `From`/`To` fields, and search-result snippets are discovery evidence unless an accepted rule promotes them. The parser should retain the original message, archive URL, Message-ID or issue identifier, parsed date, source line or body location, hostname token, and extraction method.

For text sources, apply placeholder, template, OCR, typo-shape, duplicated-suffix, IP-like, public-suffix-only, and non-ASCII checks. A typo filter may compare the registrable label against hosts in the baseline, but it must not silently delete a legitimate novel host; every rejection needs a reason in the exclusion ledger.

## 7. Directories, catalogs, and dated documents

DMOZ/RDF, historical directories, library catalogs, subject gateways, company indexes, government filings, technical manuals, RFC/HOWTO collections, magazines, patents, and other dated documents are useful discovery surfaces. Their treatment depends on the source’s native semantics:

* A dated page with an exact outbound anchor can support a dated link record when the page’s own date is documented and the task rule accepts link evidence.
* A catalog dump or directory snapshot usually identifies a name but not a target-host capture year; keep it as a candidate unless a year-specific web observation is present.
* A publication date proves that the document existed then, not necessarily that every URL it mentions served a website in that year.
* Aggregate counts without a per-record locator are not sufficient for an auditable annual row.

Keep the edition, page or record identifier, original URL, date field, source hash, and extraction location. OCR-derived strings need an additional spelling and placeholder review.

## 8. Registries, RDAP, WHOIS, and DNS surveys

RDAP, historical WHOIS, registry notices, zone files, and DNS surveys are valuable for candidate generation and for identifying the year of a creation or DNS observation. They do not automatically prove continuous registration in later years, that the name served HTTP content, that a website rather than mail/FTP/infrastructure used the hostname, or that a current record describes the historical state without deletion and re-registration.

The safe workflow is to preserve the registry/DNS event as a typed candidate record, then seek exact-host web evidence for the target year. Creation or approval dates should be credited only to the year directly supported by the source. When a source is authoritative but lacks website semantics, retain it in a separate research or candidate layer rather than discarding it or promoting it without qualification.

## 9. Personal-hosting and free-hosting ecosystems

Subdomain platforms can expose many historically used hostnames that ordinary root-domain searches miss. Useful discovery families include free hosting, ISP homepages, university accounts, redirect services, dynamic-DNS providers, and regional personal-page platforms.

The correct procedure is platform-wide CDX discovery followed by exact-host verification. A platform name, a path, or a current DNS response is not itself evidence that each historical subdomain hosted a webpage in the target year. Keep a platform registry containing query form, access method, covered years, result semantics, root-host exclusions, saturation status, and rate-limit behavior.

## 10. Modern datasets and post-window graphs

Common Crawl, modern host graphs, DNS Census, later national archives, and later link graphs can be useful for generating candidates or measuring source overlap. Their crawl year must remain explicit. They must not be backdated to 1996–2001 merely because a hostname appears plausible or because a later graph links to it.

When a later dataset has a defensible year, place its records in the corresponding later-year file or a clearly labeled research layer. When the year cannot be assigned to the hostname, keep the records in Candidate-Pool. Maintain separate manifests for post-window outputs so they can receive appropriate credit without contaminating the historical annual masters.

## 11. Autonomous and intelligent source discovery

The most reusable intelligent workflow is a measured closed loop:

1. Generate hypotheses about source families from archive conventions, national registry structures, historical software collections, dated communication systems, and known web-hosting patterns.
2. Probe each hypothesis with a bounded, reproducible test that records access route, coverage, date semantics, expected evidence strength, cost, and overlap with the baseline.
3. Run source-specific adapters or a generic adapter only after the source schema is documented.
4. Extract hostnames and evidence into an append-only ledger, preserving raw and normalized values.
5. Score novelty only after exact baseline subtraction and hostname validation.
6. Route undated or weakly dated observations to Candidate-Pool rather than forcing an annual assignment.
7. Feed yield, overlap, access failures, evidence failures, and parsing errors back into the source queue.
8. Continue long-running jobs with checkpoints, restart-safe state, and periodic manifests.

This is an intelligent scientific-discovery problem, not merely a bulk-download problem. Automation should reduce repeated work, compare competing hypotheses, learn from saturated or blocked sources, and preserve negative knowledge so future searches move toward independent evidence.

## 12. Evidence ledger and reproducibility requirements

Every accepted annual row should retain, at minimum:

* exact hostname and target year;
* source family and dataset/item identifier;
* original URL or recovery URL;
* capture or observation timestamp and the field that supplied the year;
* HTTP status and MIME type when available;
* message identifier, archive member, line number, byte offset, row number, or another stable locator;
* source-file identity and cryptographic hash when available;
* extraction script, version, parameters, and normalization decision;
* validation result and any exclusion or promotion reason.

Maintain separate files or database tables for annual masters, Candidate-Pool, raw discoveries, rejected records, research-only material, and source-saturation history. Annual files must be sorted, unique within year, and disjoint from the final candidate pool. A candidate promoted into an annual file must be removed from the active candidate view while remaining traceable in the ledger.

## 13. Quality-control checklist

Before merging a record into an annual master:

* parse the exact hostname from the original source rather than inferring it from a parent or sibling;
* apply hostname syntax, label-length, public-suffix, TLD/delegation, duplicate-suffix, placeholder, and IP-like checks;
* bind the year to the source’s capture/observation field, never to download time or local mtime;
* verify source URL, original URL, locator, source identity, and evidence type;
* compare against the current benchmark by exact `(hostname, year)` identity;
* keep the fixed TLD English-share model separate from evidence admission;
* preserve uncertain, blocked, duplicate, malformed, and undated rows with explicit reasons;
* perform a random, source-stratified evidence audit before accepting a large batch;
* check sortedness, uniqueness, annual/candidate disjointness, and reproducibility of the final outputs.

## 14. Source ledger and negative knowledge

Every explored source should have a ledger entry with source family and identifier, access URL or acquisition route, coverage years and date semantics, extraction adapter and reproducibility status, novelty and overlap assessment, failure reason or restriction, and the next action such as scale, pause, verify, quarantine, or retire.

HTTP 401/403, robots restrictions, rate limits, empty results, source duplication, and parsing failures are legitimate research outcomes. Record them so autonomous discovery can shrink the search space without treating a blocked source as proof that the underlying data does not exist.

## 15. Summary of reusable method families

**Strong annual evidence:** year-scoped exact-host CDX/CDXJ, documented source-page crawl records, exact HTTP-200 snapshots, and institutional datasets whose year field is explicitly a web-observation year.  
**Candidate discovery:** DNS/RDAP/WHOIS, registries, directories, e-mail/Usenet mentions, later link graphs, modern Common Crawl-derived graphs where permitted, and undated URL inventories.  
**High-value engineering:** streaming and range parsing, per-year CDX requests, checkpointed queues, SQLite evidence stores, PSL/IANA validation, source hashes, baseline fingerprinting, independent calculator parity checks, and source-saturation ledgers.  
**Frequent failure modes:** cross-year URL-key collapse, treating a target link as a target capture, inferring `www.` from a bare host, using creation/DNS dates as web presence, stale baselines, repeated source overlap, unverified URL lists, and counting raw discovery rows instead of baseline-external unique hostname-years.

## 16. Scope and limitations

This document is a reusable methods inventory derived from the available project materials. It intentionally does not identify individual contributors, disclose individual growth, or publish source-specific discovery totals. The active SPEC, evidence rulings, and official merge audit remain authoritative when a method description conflicts with a later project decision.

## 17. Arquivo.pt CDXJ collection packages and raw-range provenance

An effective way to preserve dated web evidence from a large family of institutional collections is to process the provider's CDXJ datasets as immutable source collections. The reusable pattern is:

1. Keep the provider collection identifier, dataset URL, collection name, retrieval metadata, and local source-file hash. Do not replace a collection identifier with an informal description whose meaning has not been documented by the provider.
2. Stream the CDXJ data and retain the exact hostname, capture timestamp, original URL, HTTP status, MIME type, digest, archive member information, and the source row.
3. When a source is obtained by byte ranges, retain the range start/end, the range SHA-256, the byte offset of the source row, the local raw range file, and the code and parameters used to reconstruct it. A hash of the reconstructed range must match the ledger before the row is accepted.
4. Bind the annual file to the source capture timestamp, not to the download date, local file time, or package creation date. A source collection with a documented capture year may enter that corresponding annual file; it must not be placed in Candidate-Pool merely because it is an aggregate collection.
5. Compare the normalized `(hostname, year)` key against the current baseline by streaming sorted files. Keep the raw source row and the normalized decision together so that a later merge can be reproduced without downloading the source again.
6. Run an independent calculator-parity check and a reproducible random evidence audit. The audit should verify annual membership, hostname grammar, timestamp-year binding, original-URL hostname, source identity, exact CDXJ row, byte offset, and range hash. Report the audit pass rate separately from the source's local calculation; neither is an official acceptance decision until the organizer's merge audit is complete.

This pattern is especially useful for post-window annual records and other independently archived web collections. It also illustrates a general rule: a large, well-indexed source can be valuable even when it adds no records to the 1996--2001 core window, but its dated records must remain in their own year files and must not be backdated or mixed into Candidate-Pool.
