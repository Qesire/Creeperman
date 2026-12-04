"""Count real TCP connections for identical offline HTTP/1.1 requests.

The old factory is loaded from the requested Git revision. No synthetic delay
or production server is used, and connection counts are the primary outcome.
"""
import argparse
import ast
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import platform
import socket
import subprocess
import threading
import time

from creeperman.source_frontier import http_fetcher


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reference", required=True)
    parser.add_argument("--requests", type=int, default=20)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    if args.requests < 2 or args.out.exists():
        parser.error("at least two requests and an unused output path are required")
    root = Path(__file__).resolve().parents[1]
    reference = subprocess.run(["git", "rev-parse", args.reference + "^{commit}"], cwd=root,
                               check=True, capture_output=True).stdout.decode().strip()
    baseline = subprocess.run(["git", "show", reference + ":src/creeperman/source_frontier.py"], cwd=root,
                              check=True, capture_output=True).stdout
    imports = ast.parse("import threading\nfrom urllib.request import HTTPRedirectHandler, Request, build_opener\n"
                        "from urllib.error import HTTPError\nfrom http.client import HTTPException, IncompleteRead\n")
    imports.body.extend(node for node in ast.parse(baseline).body
                        if isinstance(node, (ast.FunctionDef, ast.ClassDef))
                        and node.name in ("NoRedirect", "ResponseReadError", "http_fetcher"))
    old = {}
    exec(compile(imports, "reference_http_fetcher", "exec"), old)
    body, results = b"synthetic HTTP entity; no production evidence", {}
    state = {"connections": 0, "requests": 0}

    class Server(ThreadingHTTPServer):
        def get_request(self):
            connection, address = super().get_request()
            connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            state["connections"] += 1
            return connection, address

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        def log_message(self, *_): pass
        def do_GET(self):
            state["requests"] += 1
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    prior = os.environ.get("no_proxy")
    os.environ["no_proxy"] = "*"
    try:
        for label, factory in (("reference", old["http_fetcher"]), ("pooled", http_fetcher)):
            state.update(connections=0, requests=0)
            server = Server(("127.0.0.1", 0), Handler)
            thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": .01}, daemon=True)
            thread.start()
            fetch = factory("Creeperman connection fixture")
            try:
                started = time.perf_counter()
                for ordinal in range(args.requests):
                    code, _, received = fetch(f"http://127.0.0.1:{server.server_port}/{ordinal}")
                    assert code == 200 and received == body
                results[label] = {**state, "wall_seconds_single_sample": time.perf_counter() - started,
                                  "received_entity_bytes": args.requests * len(body)}
            finally:
                if callable(getattr(fetch, "close", None)):
                    fetch.close()
                server.shutdown()
                server.server_close()
                thread.join()
    finally:
        if prior is None:
            os.environ.pop("no_proxy", None)
        else:
            os.environ["no_proxy"] = prior
    assert results["reference"]["connections"] == args.requests
    assert results["pooled"]["connections"] == 1
    assert results["reference"]["requests"] == results["pooled"]["requests"] == args.requests
    report = {"schema": "source-http-pool-benchmark-v1", "data_kind": "synthetic_fixture",
              "reference_commit": reference, "python": platform.python_version(),
              "protocol": "loopback HTTP/1.1", "entity_sha256": hashlib.sha256(body).hexdigest(),
              "reference_source_sha256": hashlib.sha256(baseline).hexdigest(),
              "code_sha256": {path: hashlib.sha256((root / path).read_bytes()).hexdigest()
                  for path in ("src/creeperman/source_frontier.py", "src/creeperman/source_http_transport.py")},
              "results": results, "production_eed": None,
              "limitations": "Connection count is deterministic; one loopback timing sample is not WAN throughput."}
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
