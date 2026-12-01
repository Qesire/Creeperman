"""Measure one cold and one resumed local Temporal batch on a selected checkout."""
import argparse
import asyncio
import hashlib
import json
from pathlib import Path
import runpy
import sys
import tempfile
import time
from types import SimpleNamespace
import uuid


def make_shards(root):
    paths = []
    for i in range(4):
        path = root / f"{i}.cdxj"
        with path.open("w", encoding="ascii", newline="\n") as output:
            for n in range(60000):
                host = "same.org" if n % 10000 else f"residual{i}.com"
                output.write(f'- 19990101000000 {{"url":"http://{host}/doc/{i}/{n}","status":"200","mime":"text/html"}}\n')
            output.write("broken row\n")
        paths.append(path)
    return paths


async def measure(checkout, temporal_cli, root):
    from temporalio.testing import WorkflowEnvironment
    from creeperman.core import audit_binding, canonical, sha
    from creeperman.local_node import ready, serve, submit

    make = runpy.run_path(str(checkout / "examples/make_fixture.py"))["make"]
    baseline, audit, model, _ = make(root / "authority")
    ledger = root / "ledger.jsonl"
    ledger.touch()
    pointer = root / "current.json"
    pointer.write_bytes(canonical({"ledger": ledger.name, "sha256": sha(ledger),
                                   "authority": audit_binding(audit, model)[0]["id"]}))
    shards = make_shards(root)
    args = SimpleNamespace(shard=shards, source_id="bench", origin_family="synthetic_fixture", no_wait=False)
    async with await WorkflowEnvironment.start_local(dev_server_existing_path=str(temporal_cli)) as env:
        port = int(env.client.service_client.config.target_host.rsplit(":", 1)[1])
        config = {"state": str(root), "baseline": str(baseline), "audit": str(audit), "model": str(model),
                  "reviewed_pointer": str(pointer), "port": port, "edge_workers": 4}
        roles = {role: uuid.uuid4().hex for role in ("hub", "edge")}
        for role, instance in roles.items():
            (root / f"{role}.process.json").write_bytes(canonical({"instance": instance}))
        workers = [asyncio.create_task(serve(config, role, instance)) for role, instance in roles.items()]
        try:
            await ready(config, 20)
            start = time.perf_counter()
            result = await asyncio.wait_for(submit(config, args), 120)
            cold = time.perf_counter() - start
            start = time.perf_counter()
            repeat = await asyncio.wait_for(submit(config, args), 30)
            warm = time.perf_counter() - start
            receipt = result["receipt"]
            if not repeat["reused"] or repeat["receipt"] != receipt or receipt["original_rows"] != 24:
                raise ValueError("batch result or resume mismatch")
            return {"cold_seconds": cold, "resume_seconds": warm, "rows": receipt["original_rows"],
                    "quarantined": receipt["quarantined_rows"], "receipt_sha256": hashlib.sha256(canonical(receipt)).hexdigest()}
        finally:
            for role, instance in roles.items():
                (root / f"stop-{role}-{instance}").touch()
            await asyncio.gather(*workers)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--checkout", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--temporal-cli", type=Path, required=True)
    args = parser.parse_args()
    checkout = args.checkout.resolve(strict=True)
    if not (checkout / "src/creeperman/local_node.py").is_file():
        parser.error("checkout must provide the local node")
    sys.path.insert(0, str(checkout / "src"))
    with tempfile.TemporaryDirectory() as folder:
        result = asyncio.run(measure(checkout, args.temporal_cli.resolve(strict=True), Path(folder)))
    print(json.dumps(result))


if __name__ == "__main__":
    main()
