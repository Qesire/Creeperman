# D122 source recovery

The original role reproduction below applies to D122 commit
`0b507a7def101f05471f73983225d74bf73eab37`. For the current D123 implementation,
use [the D123 role release instructions](../d123/README.md), including its rebased
worker patch and new checksums.

The package under `src/creeperman` integrates the recovery changes with the local source pipeline. The Hub retains authority over custody, dispatch, storage, permits, lease generation and settlement. A notification carries only the job, recovery ID and generation. The durable worker journal is written before acknowledgement.

## Reproduce the deployed modules

Use a separate clean checkout with LF line endings for each role. From the repository root, use one of the following pairs of commands. The checks cover the Python modules changed by D122. They do not describe an entire host image.

### Source Hub

```sh
git apply --whitespace=nowarn scripts/d122/cloud-hub.patch
sha256sum -c scripts/d122/hub.sha256
```

The deployed Hub uses the original v1 scan cursor. The integrated source keeps the v2 storage-aware cursor. Keep these variants in separate release directories.

### Source consumers

```sh
git apply --whitespace=nowarn scripts/d122/cloud-worker.patch
sha256sum -c scripts/d122/worker.sha256
```

The worker variant reserves 4 GiB of disk plus a 64 MiB margin for new downloads. The running workers share the same D122 module hashes. Preserve the trailing line breaks in the patches for byte verification.

## Runtime

Use the project's existing node configuration and supervisor. The additive queue migration starts with directed scheduling disabled on a new database. In the Hub table `d122_mode`, mode 0 disables priority recovery, mode 1 enables the selected pilot, and mode 2 enables eligible jobs. Existing queues keep their mode. Only seed reviewed historical jobs from the authoritative queue. Keep the worker journal, checkpoints and delivery receipts intact across restarts. Set `CREEPERMAN_TRACE_DIR` to a private writable directory to enable hourly process traces.

The optional notification bridge uses an existing DynamoDB table with a string partition key `pk`. Set `CREEPERMAN_TABLE` to its name and configure AWS credentials through the SDK credential chain. Install the worker extras and the AWS CRT bindings for the Windows launcher. The scripts use SSH aliases `creeperman-azure`, `creeperman-aws`, `creeperman-sy2` and `creeperman-gcp`. Configure the SSH identities and verified host keys outside the repository. Each remote uses the corresponding project edge directory and its virtual environment.

Run `python scripts/d122/manage.py inspect` to check the table and `python scripts/d122/manage.py validate` to validate the stack template. Use `control.ps1 check` before starting a single Windows bridge. Cloud resource creation, table indexing and switching the sender on are separate operator actions. The normal checker rotates bounded batches of primary keys. Rebuild the rotation cohort after a pause. The Hub can process local due work while the bridge is offline.

For offline evidence triage, set `CREEPERMAN_TRIAGE_INPUT` to the private metadata file. The optional Lambda triage command sends only the selected summary fields. Review and settlement remain separate.

## Tests

```sh
python -m pytest tests/test_source_d122_*.py
python -m pytest scripts/d122/test_w5.py
```

The AWS tests use synthetic summaries. Production inventories, source material, databases, credentials, user-specific paths and collection results are excluded.

## D123 bridge placement and batching

The same foreground owner now runs under Linux `systemd` on SY2 or the existing
Windows launcher. Up to ten SQS hints share one indexed Hub verification and one
durable worker inbox transfer. Each hint keeps its original job/recovery/generation
identity; the worker still obtains the lease from the Hub. The existing projection
pacing, conditional revisions, due checker and DynamoDB capacity remain in place.

See [SY2 installation, IAM policy, acceptance and rollback](D123_BRIDGE.md).
`bridge.service` is an installation template; it does not create an EC2 instance,
table, index, queue, role, or live deployment. The D122 role patches and checksums
above still describe the original deployed modules.

```sh
python -m pytest scripts/d122/test_w5.py scripts/d122/test_d123_bridge.py
```
