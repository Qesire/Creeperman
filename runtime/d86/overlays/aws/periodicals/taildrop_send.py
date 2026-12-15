"""Verify one AWS OCR batch. Only --send invokes Tailscale's file transport.

    python3 -B taildrop_send.py RAW_SHA256 [--plan PLAN_SHA256 --seq 1] [--send]

Install taildrop_recv.py alongside this file. Never reuse a (plan, seq) pair
for different bytes. A sent packet is not an acknowledgement of ingestion.
"""
import argparse
import ipaddress
import json
import os
from pathlib import Path
import stat
import subprocess
import sys

from taildrop_recv import AZURE, AWS, SOCK, MAX_GZ, check_receipts, ensure, name_for, pack_slot, sha


TS = ["/usr/bin/tailscale", "--socket=" + SOCK]


def target():
    # Only the two previously verified stable node identities. No target override.
    s = json.loads(subprocess.run(TS + ["status", "--json"], stdin=subprocess.DEVNULL,
                                  stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                                  check=True, timeout=8).stdout)
    me = s["Self"]
    ensure(s["BackendState"] == "Running" and sha(me["ID"].encode()) == AWS, "wrong sender")
    peer, = [r for r in s["Peer"].values() if sha(r["ID"].encode()) == AZURE]
    ensure(peer["Online"] and peer["OS"] == "linux" and peer["UserID"] == me["UserID"]
           and not peer.get("Tags") and peer["TaildropTarget"] == 1, "Azure target unavailable")
    addr, = [ip for ip in peer["TailscaleIPs"]
             if ipaddress.ip_address(ip) in ipaddress.ip_network("100.64.0.0/10")]
    return addr + ":"


def read_packet(digest):
    root = Path.home() / "Creeperman/work/aws-edge/recall/inbox"
    ensure(root.resolve(strict=True) == root, "unexpected roots")
    path = root / (digest + ".jsonl.gz")
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as fd:
        s = os.fstat(fd.fileno())
        ensure(stat.S_ISREG(s.st_mode) and 0 < s.st_size <= MAX_GZ, "unexpected packet")
        blob = fd.read(MAX_GZ + 1)
        t = os.fstat(fd.fileno())
        ensure(s.st_size == len(blob) and s.st_ctime_ns == t.st_ctime_ns, "packet changed")
    return blob


def send(digest, plan=None, seq=None, *, commit=False):
    name = name_for(digest, plan, seq)
    blob = read_packet(digest)
    info = check_receipts(blob, digest)
    packet = pack_slot(blob, digest, name) if plan is not None else blob
    if commit:
        # Feed the verified in-memory copy, never a user-controlled path as root.
        subprocess.run(["/usr/bin/sudo", "-n", "--", *TS, "file", "cp",
                        "--name=" + name, "-", target()], input=packet,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                       timeout=90, check=True)
    return dict(info, name=name, sent=commit)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("digest")
    p.add_argument("--plan")
    p.add_argument("--seq", type=int)
    p.add_argument("--send", action="store_true")
    a = p.parse_args()
    print(json.dumps(send(a.digest, a.plan, a.seq, commit=a.send)))


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        sys.exit("OCR send failed: " + type(exc).__name__)
