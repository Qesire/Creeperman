# Native inspection evidence recovery — 2026-12-09

Production report at 22:01 Beijing time: 6 ISO checks, 781 range requests, 54.25 MiB, largest probe 4,647 URL / 1,918 hosts, 21 pending reviews, zero new EED. The reported deployment is d4948d6. The original probe profile published counts but discarded actual URL identities. CaptureEvidence required a completed parser result and an explicit year hint.

This increment preserves up to 8192 compact distinct-host leads (512 KiB frame budget) in the existing immutable authenticated inspection receipt, including exact URL, decoded/native locator, member and possible-year mask. Overflow is reported. The original version and receipt SHA bind discovery provenance. The existing source inspection storage-release protocol continues after the Hub commits the receipt. No original body is retained for lead recovery. CaptureEvidence reads committed receipts, including paused originals, applies the same exact B/A filtering as completed parsers, and uses the existing archive lookup and central settlement. A lead is a search hypothesis only; the archive capture date and existing index verification establish the award. Source feedback attaches actual retained HTTP cost receipts rather than inventing a parser result.

Previously completed parser results are rescreened once under the new screen revision. Explicit source/member year hints remain scoped; a fully undated reference uses all six core years, filtered by exact B/A. Ordinary text URL observations now enter the existing evidence lane. The old 1,918-host counts-only receipt cannot reconstruct the actual identities; use existing parser results or retained caches first, then an explicit targeted reinspection if worthwhile. This release does not reset old inspection budgets or download finished originals automatically.

## Production acceptance

- Upgrade controller Hub/CaptureEvidence/settlement and both Workers to the same release.
- Inspect the 21 retained parser jobs' rescreen receipts and capture target queue, including outside-B/A keys, physical requests, and awarded EED.
- Activate the bulk inventory scopes from the following integration increment, and verify actual native scrape requests and catalog-to-claim counts.
- Require a real paused inspection receipt with leads to be screened, an independently corroborated capture to reach the existing authoritative ledger, and duplicate/restart replay to preserve the same award. The test inputs in this change are fixtures, not production yield.
