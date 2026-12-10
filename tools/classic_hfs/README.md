# Classic HFS reader

This read-only bridge uses CiderPress II DiskArc at commit
`47f2729533f6ca0360f31cd663d646aa07338c8b` (Apache-2.0). DiskArc handles the
catalog B-tree, overflow extents, allocation blocks, directory traversal, data
forks, resource forks and Macintosh filenames. Creeperman only decodes the
small Apple Partition Map carrier and adapts DiskArc's block requests to an
existing seekable source stream.

## Build and activate

Install **.NET SDK 10.0.405**, pinned by the local `global.json`. The pinned `DiskArc.csproj` and
`CommonUtil.csproj` target `net10.0`; the older .NET 8 statement in the upstream
README does not describe these project files.

From the repository root:

```sh
python scripts/build_classic_hfs.py
export CREEPERMAN_HFS_HELPER="$PWD/work/classic-hfs/publish/Creeperman.Hfs.dll"
export CREEPERMAN_DOTNET=dotnet
PYTHONPATH=src pytest -q tests/test_source_hfs.py tests/test_source_media.py
```

The script checks the exact upstream commit and rejects modified tracked
upstream files, builds the bridge, copies license notices, and records source
and binary SHA-256 values in `reader-manifest.json`. An existing checkout and
SDK executable can be supplied with `--source` and `--dotnet`. The build
directory contains dependencies and output only; no original source media is
read by the build.

The script runs both SDK selection and `publish` from `tools/classic_hfs`, so
this directory's `global.json` governs the build even when another SDK is
installed or the caller's directory has a different SDK policy. Roll-forward
is disabled. CI installs the SDK from the same file; installing an SDK alone
does not override a newer SDK already present on a hosted runner. The build
manifest records the effective SDK policy and the `global.json` SHA-256.

For a Windows worker, build with the .NET 10 SDK on Windows and set the same
environment variables in PowerShell. A self-contained package can also be
created with `--runtime win-x64 --self-contained`; point
`CREEPERMAN_HFS_HELPER` at `Creeperman.Hfs.exe` from that package. Runtime
packaging for another platform requires that platform's publish dependencies.
Linux integration is covered by the accompanying synthetic tests. Windows
execution must be checked on the target worker before rollout.

## Runtime boundaries

The helper receives only the partition length and requests bounded byte ranges
over standard input/output. It never receives an original path or URL. Python
serves those requests from the same retained file or `RangeReader` used by the
other parsers, retaining its cache, request budgets and version checks. The
helper keeps one 64 KiB source block and streams file forks. It does not copy
an image or open HTTP connections. Both the source stream and DiskArc chunk
access are read-only. Closing or aborting the Python reader closes the helper;
the borrowed original remains open.

`source_hfs.reader_identity()` fingerprints the installed bridge, libraries
and runtime directory identity, and performs a five-second-bounded
`--identity` handshake to confirm the actual runtime and read-only protocol.
Handshake results are cached by installation signature, with a periodic
60-second recheck for unusual runtime locations. Cache timers, installation
paths and file modification times do not change the semantic revision;
helper/library contents and the actual runtime build do. Installing a shared .NET runtime invalidates the probe
even if the `dotnet` executable itself is unchanged. Missing reader failures
carry `capability_id=classic_hfs` and this revision, allowing the source queue
to block until that capability changes. Editing an unrelated text rule does
not wake the blocked HFS work.

The supported view is classic HFS, either bare or in an Apple Partition Map.
The pinned backend supports volumes up to 4 GiB and files smaller than 2 GiB.
HFS+, HFSX and embedded HFS+ wrappers remain explicitly unsupported. ISO and
HFS on the same physical image produce separate view outcomes. Successful ISO
traversal does not mark an unparsed HFS view complete.

File identity includes partition offset/index, catalog CNID, fork and native
filename bytes. A file with Macintosh type `TEXT` or `HTML` is recognized even
without an extension. MacRoman is the default HFS text encoding, with BOMs and
explicit native encoding declarations retaining their existing precedence.
Filesystem creation/modification times are recorded as filesystem metadata;
they do not grant a target website an observed year.

The reader exposes both forks. Application-specific resource fork decoding is
not part of this bridge: a nonempty resource fork creates a visible
`hfs_resource_fork_unparsed` coverage gap while its parseable data fork is
processed. Unrecognized member formats and damaged members likewise produce
explicit gaps. No regex is applied to arbitrary binary resources.

## Fixtures and checks

`tests/fixtures/classic_hfs.json` contains a compressed synthetic image created
with the independent `machfs` writer. Its bytes and expected data/resource fork
contents are recorded with SHA-256. It contains only invented `.example.org`
URLs. Tests cover bare HFS, APM, mixed ISO/HFS, exact forks and filenames,
metadata-only dates, corrupt views, missing capabilities, and budget failure
propagation. Integration tests require the built helper; the non-helper
capability/map checks run without .NET.

`classic_hfs_fragmented.json` adds a synthetic image created by the separate
fixture-only writer in `tests/fixtures/hfs_fragmented`. Its interleaved data
and resource forks are independently read back by `machfs==1.3` before
packaging; each has more than three extents, requiring the overflow B-tree.
The runtime tests check complete fork hashes, seeks to the final fragment,
all 64 invented URLs, and the absence of website-year attribution despite
filesystem timestamps explicitly set to 1998. To regenerate it, build the
fixture project's `.csproj` with the same `DiskArcSource` property, run its
DLL with a temporary output image path, then invoke
`tests/fixtures/package_fragmented_hfs.py` with that path.

`.github/workflows/classic-hfs.yml` builds and tests this capability on Linux
and Windows and retains the helper package plus manifest. This workflow is
prepared as a reviewable CI change; its remote jobs must pass before rollout.
