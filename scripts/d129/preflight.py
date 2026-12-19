"""Run two isolated Hub boots on loopback, never opening a live ledger."""
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import time


def preflight(src, overlay=None):
    # The release check can overlay only the staged modules. Use the real
    # interpreter and entry point, including Frontier setup and owner locks.
    program = """
import sys
sys.path.insert(0, sys.argv.pop(1))
import creeperman
extra = sys.argv.pop(1)
if extra:
    creeperman.__path__.insert(0, extra)
from creeperman.source_hub import main
main()
"""
    runs = []
    with tempfile.TemporaryDirectory() as stage:
        root = Path(stage)
        secret = secrets.token_hex(32)
        token = root / "fixture"
        token.write_text(secret, encoding="ascii")
        for cycle in ("cold", "warm"):
            stop, hb = root / (cycle + "-stop"), root / (cycle + "-pulse")
            argv = [sys.executable, "-IB", "-c", program, str(src), str(overlay or ""),
                    "--state", str(root / "hub"), "--source-db", str(root / "empty.sqlite3"),
                    "--host", "127.0.0.1", "--port", "0", "--inspection-slots", "auto",
                    "--heartbeat", str(hb), "--stop-file", str(stop), "--token-file", str(token)]
            t = time.monotonic()
            env = {k: v for k, v in os.environ.items() if not k.startswith("CREEPERMAN_")}
            env["CREEPERMAN_TRACE_DIR"] = str(root)
            with (root / (cycle + ".log")).open("wb") as log:
                proc = subprocess.Popen(argv, cwd=root, env=env, stdout=log, stderr=log,
                                        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
            try:
                while True:
                    if proc.poll() is not None or time.monotonic() - t > 60:
                        raise RuntimeError("isolated Hub bootstrap failed or timed out")
                    if hb.exists():
                        pulse = json.loads(hb.read_bytes())
                        if pulse.get("ready"):
                            break
                    time.sleep(.05)
                ready = time.monotonic()
                # Windows venv launchers create an interpreter child. Match
                # the heartbeat against this isolated boot's own bound event.
                assert pulse["phase"] == "ready" and (os.name == "nt" or pulse["pid"] == proc.pid)
                assert any(json.loads(line)["event"] == "hub_bound"
                           for f in root.glob("trace-*-"+str(pulse["pid"])+".jsonl")
                           for line in f.read_bytes().splitlines() if line.endswith(b"}"))
                addr = json.loads((root / (cycle + ".log")).read_bytes().splitlines()[0])["listening"]
                assert addr[0] == "127.0.0.1"
                conn = HTTPConnection(*addr, timeout=8)
                try:
                    for route in ("status", "claim"):
                        data = None if route == "status" else json.dumps(
                            dict(worker="fixture", pull_id=cycle, formats=["cdxj"], count=1))
                        conn.request("GET" if data is None else "POST", "/v1/" + route, body=data,
                                     headers={"Authorization": "Bearer " + secret, "Content-Type": "application/json"})
                        response = conn.getresponse()
                        value = json.loads(response.read())
                        assert response.status == 200
                        if route == "status":
                            assert value["ready"] and value["phase"] == "ready"
                        else:
                            assert value["items"] == []
                finally:
                    conn.close()
                drained = time.monotonic()
                stop.touch()
                assert proc.wait(timeout=30) == 0
                final = json.loads(hb.read_bytes())
                assert final["phase"] == "stopped" and final["ready"] is False
                runs.append(dict(boot=cycle, ready_s=round(ready-t, 3),
                                 status_and_claim_s=round(drained-ready, 3),
                                 stop_s=round(time.monotonic()-drained, 3)))
            finally:
                if proc.poll() is None:
                    stop.touch()
                    try:
                        proc.wait(timeout=12)
                    except subprocess.TimeoutExpired:
                        proc.terminate()
                        proc.wait(timeout=5)
    return runs


if __name__ == "__main__":
    print(json.dumps(preflight(Path(__file__).resolve().parents[2] / "src")))
