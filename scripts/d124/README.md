# D124 release and offline operations

This release starts from merged D123 main
`7f0b168e01692f4b1ccd8542dd6b638904b7b75a`. It fixes a reproducible budget-rejection
lease loop, prepares a complete Hub authority migration, separates the bridge's
authority directory from worker directories, and builds evidence workplans from
retained results. The AWS calculator evaluates capacity; it does not deploy a
baseline provider or change resources.

Use clean, separate release checkouts pinned to the D124 commit being deployed,
with LF line endings. Production paths, tokens, task records and migration bundles
remain in private operations storage. This directory contains code and release
manifests, not production data or a production acceptance claim.

## Role variants

The original Hub patch and the rebased D123 worker patch still apply. Apply only
the patch for that checkout's role, then verify the new D124 manifest:

```sh
# Hub checkout
git apply --check scripts/d122/cloud-hub.patch
git apply --whitespace=nowarn scripts/d122/cloud-hub.patch
sha256sum -c scripts/d124/hub.sha256
```

```sh
# Worker checkout
git apply --check scripts/d123/cloud-worker.patch
git apply --whitespace=nowarn scripts/d123/cloud-worker.patch
sha256sum -c scripts/d124/worker.sha256
```

The two manifests cover twelve runtime/operations modules, including the D123
role adjustments and D124 changes. They do not attest to the entire host image,
private config or data. Historical D122/D123 manifests continue to describe their
own releases and must not be used as the D124 checksum set.

The bridge uses the integrated scripts without a role patch:

```sh
sha256sum -c scripts/d124/bridge.sha256
```

## Deployment order

1. Upgrade the existing Hub to D124, then each worker through the existing role
   supervisor. Keep the old release directories. Verify rejected-budget receipts
   preserve actual/unknown costs, return an idempotent terminal ACK and release
   their lease. The worker also supports the old Hub's exact budget-rejection
   response. Other HTTP 400 errors retain their own handling.
2. Prepare the complete authority inventory, stopped-writer snapshot, target
   installation, candidate config and stable-entry forwarding units using
   [D124_HUB_MIGRATION.md](../../docs/operations/D124_HUB_MIGRATION.md). First start
   only `source-hub`; retain the initial slot/provider budgets for comparison.
   Bring other authority roles back one at a time after measuring their load.
3. Move the one bridge owner to its selected cloud node using the existing
   [D123 bridge procedure](../d122/D123_BRIDGE.md). After authority relocation,
   set `CREEPERMAN_BRIDGE_HUB_NODE=gcp` and an explicit
   `CREEPERMAN_BRIDGE_HUB_EDGE`. Validate that it selects the migrated authority
   edge while delivery still selects each original worker edge.
4. Run the evidence workplan on a verified retained-result snapshot on the local
   machine or AWS worker. Follow existing policy/capture/review paths for each
   condition; batch planning alone does not create a valid year or settled EED.
5. Compare control latency, lock waits, swap, service-group RSS, useful slot time,
   delivery and net EED using recorded windows and sample denominators. Change
   concurrency after the authority path has measurable headroom.

After the new Hub first writes, rollback uses its **latest** stopped-writer
snapshot; the pre-cutover Azure backup is no longer the latest authority. Finish
or preserve all new outboxes and immutable receipts before a code rollback. Keep
original journals, custody, provider costs and actual lease deadlines.

## Offline entry points

```sh
python scripts/d124/verify.py
python scripts/d124/aws_capacity.py --rcu 5 --wcu 5 --batch 1024
python -m creeperman.hub_migration --help
python -m creeperman.source_evidence_workplan --help
python scripts/d124/summarize_timeseries.py --help
```

The repository package must be installed or `src` added to `PYTHONPATH` for module
commands. See [D124_CONTROL_PLANE.md](../../docs/operations/D124_CONTROL_PLANE.md)
for the measured basis and node allocation,
[D124_EVIDENCE_WORKPLAN.md](../../docs/operations/D124_EVIDENCE_WORKPLAN.md) for
exact planner inputs/outputs, and
[D124_AWS_INFRASTRUCTURE.md](../../docs/operations/D124_AWS_INFRASTRUCTURE.md) for
baseline storage, query throughput, version consistency and Lambda budgeting.

[D124_VALIDATION.md](../../docs/operations/D124_VALIDATION.md) records the actual
offline checks and the production measurements still required.
