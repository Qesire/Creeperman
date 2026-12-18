"""Use SSH aliases backed by operator-managed keys and pinned host keys."""
import shutil
import subprocess

NODES = ("azure", "aws", "gcp", "sy2")


def validate():
    if not shutil.which("ssh"):
        raise RuntimeError("OpenSSH is required")


def remote(node, code, timeout=80):
    if node not in NODES:
        raise ValueError("unknown edge")
    cmd = ["ssh", "-T", "-o", "BatchMode=yes", "-o", "ConnectTimeout=12",
           "-o", "StrictHostKeyChecking=yes", "creeperman-" + node,
           f"cd ~/Creeperman/work/{node}-edge && umask 077 && venv/bin/python -IB -"]
    result = subprocess.run(cmd, input=code.encode(), capture_output=True, timeout=timeout)
    if result.returncode:
        raise RuntimeError(node, result.returncode, result.stderr.decode(errors="replace")[-600:])
    return result.stdout
