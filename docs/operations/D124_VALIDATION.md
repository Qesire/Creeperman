# D124 validation record

Date: 2026-12-18. Base: merged D123 main
`7f0b168e01692f4b1ccd8542dd6b638904b7b75a`.

This record describes repository tests, isolated fixtures, the supplied node CSV
and arithmetic using the repository's recorded baseline audit. It does not claim
production deployment, a production snapshot, live AWS billing verification,
recovered production leases or new EED.

## Executed checks

| Check | Actual result | What it establishes |
|---|---|---|
| `python scripts/d124/verify.py` | **395 passed, 4 skipped**, 93.46 s | D123 selection plus D124 receipt, migration, evidence and bridge cases, including existing inspection/review compatibility |
| Subsequent same-range, two-permit regression | **1 passed**, 0.53 s | Distinct unknown and confirmed attempts retain separate costs; replay is idempotent and the next byte is denied at the budget boundary |
| Hub role variant | **44 passed**, 5.92 s | Original Hub patch applies; budget exits, persisted deferral and acquisition recovery work under that variant |
| Worker role variant | **44 passed**, 5.80 s | D123 Worker patch applies; the same recovery contracts work with the deployed disk-reserve adjustment |
| Migration focused suite | **23 passed** | WAL inclusion, all selected database write fences, file consistency, hash verification, fresh staging, target config and proxy generation |
| Evidence workplan selection | **47 passed** | New planner plus existing route/review contracts; exact host/year grouping, complete provenance and rollback on corrupt retained input |
| Bridge selection | **34 passed, 1 skipped** | Existing D122/D123 flow plus independent authority edge and worker routes, invalid path handling and literal shell arguments |
| Node CSV recomputation | **276 samples read** | Per-node means, nearest-rank P95, memory minima, swap sums and independent time-window denominators |
| AWS capacity calculator | **5/5 and 25/20 scenarios executed** | Recorded audit sizes, item overhead, read/write units, packed-block scenarios and Lambda batch arithmetic |

The focused and variant selections overlap the comprehensive selection; their
counts are not additive. Four comprehensive skips are conditional platform or
dependency cases, not failed assertions. The one warning comes from the installed
third-party pytest plugin's deprecated interface.

Runtime: Linux, Python 3.12.16, SQLite 3.55.0, pytest 9.2.0. GitHub Actions provides
the repository's separate full offline, Temporal and Windows gates after push;
local results do not attest that those remote gates have completed.

## Receipt and cost behavior

The regression preserves the reported numerical case: grant 12,386,925 B, known
read 12,322,010 B, unknown cost 262,144 B, charged total 12,584,154 B and excess
197,229 B. It verifies a terminal pause, released ownership, unchanged grant and
cost, no promotion to consume, and exact replay after a lost ACK.

The compatibility path requires the inspection route, HTTP 400 and the exact old
error string. It saves the rejected checkpoint before producing the same-cost
terminal receipt. Transport ambiguity, another route or another error does not
convert the outbox. Tests also preserve monotonic cost and the unknown remainder
of the same permit.

The user subsequently supplied two different request/permit identities for the
same byte interval: an older unknown outcome and a later confirmed 206. These are
distinct physical attempts; equal ranges alone do not justify deleting the older
uncertain cost. The user's observed error summary and same-version offline
reproduction match this compatibility path. Historical HTTP response bytes were
not retained. The Windows evidence ZIP is not present in this workspace, so this
record does not claim to have independently checked all 57 requests, 56 permits,
126 events or the ZIP's digest manifest. Operational IDs remain private.

The additional fixture uses synthetic request identities and the real gate with
a shared virtual clock. It retains the failure cooldown, verifies both in-flight
and finalized reservations, replays each receipt three times, and checks a third
one-byte request is denied without adding a reservation when the two earlier
attempts have consumed the grant. It was added after the comprehensive run and
is now included in `verify.py` through its test file. Runtime source and role
hashes did not change. The available evidence establishes conservative charged
cost above the grant, not the number of bytes the older request physically sent.

## Independent implementation review

The migration reviewer found four activation issues, all corrected before the
comprehensive run: enabled empty role dictionaries omitted from the inventory;
`controller` still launching a configured worker; a new supervisor state silently
changing authority data defaults; and a specific-IP socket binding before the
Tailscale address exists. The final review checked the corrected runtime plan,
role-only first startup, custody boundaries, stable worker URL, independent bridge
routing and rollback from the latest authority state. The lease repair received a
separate review of transaction boundaries, replay and the narrow legacy fallback.

## Performance and capacity evidence

The source CSV has 60 samples for each cloud node and 36 for the desktop. Node
sample times differ; their common sample-point span is 161 s. Reported 956/960
slot-seconds imply a 120 s denominator if eight slots were constant, distinct
from the reported 180 s node sampling duration. No phase P95 values were added or
subtracted to infer a per-job critical path.

AWS estimates use `audit/baseline_summary.json`, recorded on 2026-11-24:
140,073,629 core-year keys and 2,903,845,587 annual TXT bytes. The corpus was not
rehashed in this task. The calculator has no SDK or network path; capacity is a
dedicated scenario, not verified free capacity. Lambda batch durations and packed
block encoding are explicitly assumptions. The existing 5/5 D122 workload and
minute sweep must be budgeted before adding consumers.

## Release checks and remaining production acceptance

`git diff --check` passed. The D124 role manifests cover twelve modules per role
and ten bridge files. Both role patches applied cleanly in separate temporary
checkouts; historical patches/manifests remain unchanged. The raw node CSV and
test logs remain outside public source files.

Before cutover, inventory actual process writers, all referenced private assets,
original custody, bound URLs, target paths and free space. After deployment,
verify the real stuck receipt closes, the new authority alone writes state,
existing journals replay, provider costs remain monotonic, and original cache
reuse still works. Compare matched load windows for control/lock latency, swap,
complete service-group RSS/CPU, delivery and settlement. One ACK sample cannot
establish P95; observation counts do not establish net EED.

The production 2,639-review cohort has not been mounted here. Its executable
workplan and resulting qualified keys must be generated from the retained parser
and sidecar snapshot; the planner's synthetic tests are not production yield.
