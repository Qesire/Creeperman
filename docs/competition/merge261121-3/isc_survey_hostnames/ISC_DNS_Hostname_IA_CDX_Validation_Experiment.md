# ISC DNS Hostname / Internet Archive CDX Validation Experiment

## 1. Purpose

This experiment tested a narrow question: **how often does a hostname observed
in the dated Network Wizards / Internet Software Consortium (ISC) Internet
Domain Survey also have an Internet Archive CDX record between 1996 and 2013?**

The purpose was not to estimate the completeness of the Wayback Machine and not
to prove that a host without a CDX result never served a website.  It was to
determine whether the ISC survey host lists alone should be treated as evidence
of web content for annual website-hostname records.

## 2. Input population

The evaluated population is the separate reference collection in this folder:

| File | Observation year | Normalized hostname-year records |
|---|---:|---:|
| `1996-ISC.txt` | 1996 | 7,574,715 |
| `1997-ISC.txt` | 1997 | 10,512,412 |
| **Total** | **1996-1997** | **18,087,127** |

These files derive from dated Network Wizards / ISC DNS-survey artifacts.  A
survey observation is useful evidence that a hostname was present in DNS at the
time of that survey.  It does not, by itself, establish that the hostname
served a webpage.

## 3. Sampling design

A reproducible, uniform reservoir sample of **1,800 hostname-year records** was
drawn from the combined two-file population.  The sampling random seed was
`20260905`.  Sampling was performed over records rather than deduplicated host
strings, so that each dated ISC hostname observation had the same probability
of selection.

The manifest records the sampled hostname and its ISC source year.  It is
available at:

`isc_cdx_random_audit_1800\sample_manifest.csv`

## 4. CDX query definition

Each sampled hostname was queried against the Internet Archive CDX service
using the exact-host URL prefix:

```text
https://web.archive.org/cdx/search/cdx
  ?url=<hostname>/*
  &from=1996
  &to=2013
  &fl=timestamp,original,status
  &limit=1
  &output=json
```

The query was intentionally **not** restricted to HTTP status `200`.  A
positive result therefore means that CDX returned at least one archived URL
record under that exact hostname during 1996-2013; it does not by itself assert
successful page content, content quality, or a particular HTTP status.

The exact-host query does not let a parent domain's captures satisfy a child
hostname, and it does not let a child hostname's captures satisfy the parent.

## 5. Outcome definitions

| Outcome | Definition |
|---|---|
| CDX capture | The CDX response contained at least one record for `<hostname>/*` in 1996-2013. |
| No CDX capture | A successful CDX response contained no matching record. |
| Transient error | The request failed or received a service error and required retry; this was not counted as a final no-capture result. |

## 6. Execution and error handling

The initial audit was run with four workers and up to four retries per request.
It produced 37 capture results, 1,542 no-capture results, and 221 transient
errors.  The transient-error rows were then retried separately with two workers
and up to six retries, reducing the unresolved set to one HTTP 503 result.

After a cooldown, the final unresolved hostname (`rhpc118-181.rh.dk`, source
year 1997) was queried directly.  The CDX server returned HTTP 200 with an
empty array (`[]`), so it was classified as no CDX capture.  No transient errors
remained in the final denominator.

This retry procedure matters: server-side rate limiting or temporary 5xx
responses must not be silently converted into missing-capture observations.

## 7. Final results

| Final result | Records | Share of 1,800 sampled records |
|---|---:|---:|
| CDX capture | 48 | 2.6667% |
| No CDX capture | 1,752 | 97.3333% |
| Unresolved error | 0 | 0.0000% |
| **Complete sample** | **1,800** | **100.0000%** |

The observed exact-host CDX discovery rate is:

```text
48 / 1,800 = 0.0266666667 = 2.6667%
```

## 8. Interpretation

The result shows that only **2.6667%** of this random sample had an exact-host
CDX record in the requested 1996-2013 interval.  This supports the conservative
interpretation of the ISC lists as **dated DNS-observation evidence and a
candidate source**, rather than automatically treating every listed hostname as
an annual website-hostname record.

The complementary 97.3333% is not proof that those hosts had no website.  CDX
coverage is incomplete, crawls are selective, and a host can have existed or
served content without being captured.  Conversely, a positive CDX result in
this experiment establishes only an archived URL record, because the query did
not require a successful HTTP response or inspect archived content.

## 9. Recommended evidence policy

1. Keep the ISC survey files as traceable, dated DNS evidence and as a valuable
   pool for discovery and further verification.
2. Do not promote an ISC hostname to a webpage/website annual master solely
   because it appears in a DNS survey.
3. Promote a hostname when it has additional website-level evidence, such as a
   same-year CDX capture with appropriate status/content validation, a dated
   webpage snapshot, or another source that directly demonstrates web service
   or web content.
4. Retain records that cannot yet meet the higher evidence threshold as
   candidates, together with source edition, observation date/year, original
   URL, and record location, so later evidence can be attached without losing
   discovery work.

## 10. Reproducibility artifacts

The following audit artifacts were retained outside this merged reference
folder:

`isc_cdx_random_audit_1800`

| Artifact | Role |
|---|---|
| `sample_manifest.csv` | Fixed 1,800-record sample, source years, and hostnames. |
| `cdx_results.csv` | Final outcome for every sampled record. |
| `summary.json` | Machine-readable aggregate totals. |
| `partial_results.jsonl` | Initial request outcomes. |
| `retry_results.jsonl` | Retry outcomes for initial errors. |
| `run.out.log` and `retry.out.log` | Execution logs. |

The source lists and their provenance are described in this folder's
`README.md`.

## 11. Conclusion

The experiment completed all 1,800 sampled records and found an exact-host
Internet Archive CDX record for 48 of them (2.6667%).  The ISC survey is a
strong historical DNS-discovery resource, but this result does not support
treating DNS presence alone as equivalent to evidence of a website.  It should
remain a separately preserved, auditable source whose records can be promoted
when independent website-level evidence is obtained.
