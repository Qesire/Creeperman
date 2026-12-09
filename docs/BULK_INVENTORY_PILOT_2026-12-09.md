# Bulk inventory pilot — 2026-12-09

Base: `a263adb948dcfe694404a5f3ae28e75e8e959d68`. The parser factory and text QA are already on main. Use the existing source dispatcher, transport, leases and review/settlement policy.

## First increment

- Explicit configured `ia-bulk-v1:<collection-id>:<1996..2001>:<texts|software|data|web>` seed uses IA Scraping API with `count=1000`, minimal metadata fields and `sorts=identifier asc`. Each page records the native cursor; terminal count/remaining-total inconsistency and repeated cursors are explicit errors. A topic-free page may continue using its exact retained receipt. Existing precise searches retain their original semantics.
- A contemporaneous directory with structured publication metadata can obtain a file inspection; a bulk member uses its actual collection, carrier and publication date. A native item detail preserves an original/scan relationship and date subject. A derivative PDF must bind its declared original in the same file list. These are acquisition signals only; website-year qualification stays in the current reviewer.
- The selected original goes through existing budgeted native `inspect`. Retained metadata authorizes reading rather than a score. Exact hostname-year keys are filtered as soon as a real key exists; a file-level catalog record without hostnames only permits identity/coverage deduplication. The full baseline filter cannot precede identity extraction for opaque PDF/ISO files.

## Phase 0: actual receipts and two-directory experiment

On the node with the production source database, export the task IDs of the 17 precise searches, 8 alternate searches, and their related detail tasks. With the new checkout, run:

```bash
python -m creeperman.source_bulk_inventory --source-db sources.sqlite --task-id TASK_ID --task-id NEXT_ID > funnel.json
````

The report validates retained response SHA-256 and shows the current projection per observation with exact locators. To reproject those selected observations, add `--apply` under the ordinary catalog maintenance lock on a copy or in a controlled maintenance window. No network calls occur in this command. Reprojection preserves prior HTTP receipts and schedules existing intake. It reports present-day decisions; historical decision reconstruction requires the original recorded gate decisions. For the two actual medical objects, use their retained detail receipts or request their exact MDAPI items through the existing owner, then run native inspect and review. Record unique URLs, date semantics, current B/A, qualified EED, bytes and requests. Sample additional blocked objects by carrier and edition; give them the same access and evidence policy. The production database and item IDs are required inputs, not bundled fixtures.

## Phase 1: explicit pilot scopes

Merge the following seed shape into the existing seed config using a verified collection ID; retain the rest of the active seeds. Example for a known optical collection is a proposal, with actual coverage/permissions checked by the operator:

```json
{"provider":"ia","key":"ia-bulk-v1:cd-roms:1998:software","family":"historical-optical","one_shot":true}
```

Set the existing request, response-byte and fan-out limits using the node's actual resource capacity. One thousand short records per request is the pilot default. Increase page size only after measuring retained bytes, request duration, provider acceptance and parsing cost. An interrupted cursor resumes from its committed page; provider-expired cursors require a separately recorded restart and item deduplication. The scan partitions by year/carrier and reports provider termination, not an immutable snapshot of all holdings. Add separate unknown-date partitions, native manifest inventory and independent archive-index/dump lanes in the next increment, based on verified holdings. Source operation retirement and full original receipts keep their existing exact identity/version scope.

## Qualification and throughput contracts

- A publication year, upload year, filesystem clock, OCR token or broad 1996–2001 interval is a hypothesis for inspection. The dated directory rule binds the actual physical edition and exact entry role/locator; an independently verified archive capture binds its exact year. Multiple plausible years remain an undated candidate and receive bounded indexed corroboration.
- OCR should preserve raw text and page coordinates, exclude modern scanner additions by document role and use independent visual or native URI confirmation for dubious hostname strings. Retain exact host spelling, including www and subdomains. Use existing historical TLD policy and verified introduction/delegation dates for further screening, with historical/renamed TLDs handled explicitly. A generic TLD allowlist or character substitution alone grants no score. The 50-directory audit is a stratified verification experiment, not a release of unverified OCR results.
- 300k/day at q=0.60, novelty=0.05 and mean weight=0.65 requires about 15.38 million distinct candidate host-years/day. A 50-candidate file average implies about 307,692 files/day. Prioritize direct batch CDX/WARC, historic measurement dumps, native offline website collections, and structured bulk lists; directory scans are a discovery/qualification experiment. Use actual measured per-source yield, request/byte/CPU cost and remaining scope. No extra bandit/capacity model is required for this pilot.
- Next code increment: format-aware L0/L1 profiles with exact B/A screening once identities are observed, bounded prefetch by contiguous extents, persistent native inventory coverage/refresh, a local bulk-index corroboration path, and selective text/OCR rule work orders. Keep the existing RE2 QA and production rule-adoption contract. Use the minimum necessary new adapter.

## Validation

`tests/test_bulk_inventory_pilot.py` exercises native count/sort, cursor continuation through two no-signal pages, actual catalog-to-queue PDF inspection, original binding, and count mismatch. All inputs are fixtures; they establish behavior, not production capacity. Run Linux/Windows regression before adoption and use the two real medical directories plus one high-density original for the recorded closed loop.

Protocol: [IA About Search](https://archive.org/help/aboutsearch.htm), [internetarchive Python search implementation](https://github.com/jjjake/internetarchive/blob/master/internetarchive/search.py).

## Second increment: native content profile

Native inspection now attaches `content_probe` to the same inspection receipt, including bounded distinct URL/hostname counts, exact dated and undated key counts, and the six-year potential-slot count when the local verified B and synchronized A are both available. Partial inspection and early-stop coverage remain explicit. Literal www/HTTP text is a discovery reference only. A contemporaneous directory may recognize an explicit edition matching its catalog carrier year as an acquisition witness. Site years remain the ordinary reviewer's responsibility. This first profile informs the operator; automatic value-based expansion and historical TLD introduction tables are subsequent adoption steps. The report counts candidate slots, never qualified EED. Probe profiles are generated by the existing native parsers and preserve their existing range budgets.
