# D123 role releases

This release is based on D122 commit `0b507a7def101f05471f73983225d74bf73eab37`.
The implementation is integrated in `src/creeperman` and `scripts/d122`; this
directory records the new checksums for the existing deployed role variants.

Use separate clean release checkouts with LF line endings. Pin each checkout to
the D123 commit being deployed, then run the applicable commands from its root.
The Hub keeps the legacy v1 claim cursor. The worker keeps the 4 GiB plus 64 MiB
prospective-download disk reserve through the rebased D123 worker patch; the new
claim pacing changed the old patch's context. The historical D122 patches remain
unchanged and continue to reproduce the original D122 role checksums.

## Hub release

```sh
git apply --check scripts/d122/cloud-hub.patch
git apply --whitespace=nowarn scripts/d122/cloud-hub.patch
sha256sum -c scripts/d123/hub.sha256
```

## Worker release

```sh
git apply --check scripts/d123/cloud-worker.patch
git apply --whitespace=nowarn scripts/d123/cloud-worker.patch
sha256sum -c scripts/d123/worker.sha256
```

The checksums cover the eight touched or role-adjusted Python modules, not the
entire host image or private runtime configuration. D122's old checksum files
continue to describe the original D122 release, not these changed modules.

## Bridge release

The bridge uses the integrated scripts directly; no cloud-role patch is needed.

```sh
sha256sum -c scripts/d123/bridge.sha256
```

Follow [D123_BRIDGE.md](../d122/D123_BRIDGE.md) to install the systemd unit under
the existing SY2 worker account, bind its current edge directory and instance
role, stop the Windows owner, then start the SY2 owner. The sample account and
paths are deployment placeholders. `refresh-cohort` is an explicit maintenance
command for the existing no-GSI rotation; it is not an automatic background scan.

## Order, acceptance and rollback

[D123_RESOURCE_RELEASE.md](../../docs/operations/D123_RESOURCE_RELEASE.md) gives
the role allocation, Hub configuration, protocol upgrade order, performance
model and acceptance measurements. Upgrade Hub before workers. For rollback,
finish new-protocol recovery outboxes while the new Hub is still running,
then revert workers before the Hub. Preserve journals, checkpoints, new due
times and immutable receipts. Change a role's release directory through the
existing supervisor; do not replace a live database with an older snapshot.

[D123_VALIDATION.md](../../docs/operations/D123_VALIDATION.md) records the
isolated checks. Production swap, I/O wait, ACK latency and net EED require
post-deployment measurements.
