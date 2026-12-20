"""Measure isolated D140 fixture processes for working-set calibration.

Uses the production parsers and the repository's test fixtures. No credentials,
network, automatic policy writes, or implication of worst-case memory bounds.
"""

from __future__ import annotations

import argparse
import gc
import io
import os
import platform
import subprocess
import sys
import tempfile
import time
import zipfile
from pathlib import Path

from creeperman.d140 import evidence
from creeperman.d140.common import MIB, decode, require, save, wire
from creeperman.runtime_resources import process_resident_bytes

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
from d140_support import KIND, Fleet, cdx

CASES = ("cdxj", "periodical", "html", "zip_text", "iso_text", "zip_pdf", "iso_pdf")


def peak_memory():
    if os.name == "nt":
        import ctypes as c
        from ctypes import wintypes as w

        class Counters(c.Structure):
            _fields_ = [("cb", w.DWORD), ("faults", w.DWORD)] + [
                (k, c.c_size_t)
                for k in (
                    "peak",
                    "working",
                    "pool_peak",
                    "pool",
                    "nonpaged_peak",
                    "nonpaged",
                    "pagefile",
                    "pagefile_peak",
                )
            ]

        kernel = c.WinDLL("kernel32")
        kernel.GetCurrentProcess.restype = w.HANDLE
        fn = c.WinDLL("psapi").GetProcessMemoryInfo
        fn.argtypes = (w.HANDLE, c.POINTER(Counters), w.DWORD)
        fn.restype = w.BOOL
        info = Counters()
        info.cb = c.sizeof(info)
        require(fn(kernel.GetCurrentProcess(), c.byref(info), info.cb), "GetProcessMemoryInfo failed")
        return info.peak
    import resource

    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * (1 if sys.platform == "darwin" else 1024)


def member(root, case):
    from d140_document_support import Documents, source

    f = Documents(root)
    carrier, fmt = case.split("_")
    if fmt == "pdf":
        from test_source_pdf import pdf

        body = pdf()
    else:
        body = b"README\nhttp://www.site.org/\n" + b"fixture text\n" * 3500
    suffix = "PDF" if fmt == "pdf" else "TXT"
    filler = b"\xaa" * MIB
    if carrier == "iso":
        from test_source_media import iso_file

        path = "/DOCS/ONE." + suffix + ";1"
        blob = iso_file(root, [(path, body), ("/LARGE.BIN;1", filler)]).read_bytes()
        kind = "iso9660"
    else:
        path = "docs/one." + suffix.lower()
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as archive:
            archive.writestr("other.bin", filler)
            archive.writestr(path, body, compress_type=zipfile.ZIP_DEFLATED)
        blob = buf.getvalue()
        kind = "archive-zip"
    ref = dict(format=kind, path=path, bytes=len(blob))
    f.submit(
        source(fmt, body, acquisition_qualifiers={"container": ref}, etag='"rev1"'),
        contract="member-range-v1",
        requests_max=36,
    )

    def get(url, agent, timeout, *, headers=None):
        if url.endswith("/robots.txt"):
            response = io.BytesIO()
            response.status, response.getheaders = 404, lambda: ()
        else:
            require(
                headers["If-Match"] == '"rev1"' and headers["Range"].startswith("bytes="), "full member fetch"
            )
            lo, hi = map(int, headers["Range"][6:].split("-"))
            response = io.BytesIO(blob[lo : hi + 1])
            response.status = 206
            response.getheaders = lambda: (
                ("ETag", '"rev1"'),
                ("Content-Range", f"bytes {lo}-{hi}/{len(blob)}"),
                ("Content-Length", str(hi - lo + 1)),
            )
        return response

    return f, f.restart(opener=get).tick, len(blob)


def prepare(root, case):
    if case == "cdxj":
        f = Fleet(root, soft=8 * MIB, hard=12 * MIB)
        body = b"".join(cdx(f"n{i}.example.org", digest=str(i)) for i in range(4000))
        f.enqueue(body, output=4 * MIB)
        return f, f.worker.tick, len(body)
    if case in ("periodical", "html"):
        from d140_document_support import Documents, edition, source

        f = Documents(root)
        if case == "periodical":
            body = b"Weekly news\n" + b"\n".join(
                f"1999 weekly news http://www.site{i}.com/".encode() + b" words" * 100 for i in range(500)
            )
            obj, meta = edition(root, body)
            f.submit(obj)
            return f, lambda: f.collect(meta, body), len(body)
        body = (
            "<html><body>"
            + "".join(f'<a href="https://n{i}.example.org/about">Directory</a>' for i in range(500))
            + "</body></html>"
        ).encode()
        f.submit(source("html", body))
        return f, lambda: f.collect(body), len(body)
    return member(root, case)


def measure(case):
    with tempfile.TemporaryDirectory() as folder:
        f, run, size = prepare(Path(folder), case)
        gc.collect()
        baseline = process_resident_bytes()
        before = peak_memory()
        t = time.perf_counter()
        result = run()
        elapsed = time.perf_counter() - t
        peak = peak_memory()
        require(result["state"] == "complete" and result["accepted"], str(result.get("reason")))
        pending = f.pending()
        rows = 0
        for b in pending:
            m = b["manifest"]
            records = evidence.records(f.box.file(m["batch_id"]), b["task"], m, f.limits)
            for row in records:
                if case.startswith(("iso_", "zip_")):
                    require(not row["record"].get("observed_year"), "inferred a year from a container")
                rows += 1
        require(rows > 0 and (case != "cdxj" or rows == 4000), "no verified records")
        cost = result["cost"]
        if case.startswith(("iso_", "zip_")):
            require(cost["bytes"] < size // 8, "unexpected carrier transfer")
        return dict(
            case=case,
            input_bytes=size,
            network_bytes=cost["bytes"],
            requests=cost["requests"],
            verified_records=rows,
            batches=len(pending),
            resident_before=baseline,
            process_peak_before=before,
            process_peak_after=peak,
            elapsed_ms=round(elapsed * 1000, 2),
        )


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--case", choices=CASES)
    ap.add_argument("--output", type=Path)
    opts = ap.parse_args()
    if opts.case:
        print(wire(measure(opts.case)).decode())
        return
    results = []
    for name in CASES:
        data = subprocess.check_output([sys.executable, "-B", __file__, "--case", name], timeout=240)
        row = decode(data)
        print(wire(row).decode(), flush=True)
        results.append(row)
    if opts.output:
        save(
            opts.output,
            dict(
                data_kind=KIND,
                os=platform.system(),
                python=platform.python_version(),
                cases=results,
                scope="Independent process high-water marks including fixture generation, not limits.",
            ),
        )


if __name__ == "__main__":
    main()
