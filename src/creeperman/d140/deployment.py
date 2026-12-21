"""Offline, role-separated provisioning for an already authorized persistent worker."""

from __future__ import annotations

import argparse
import os
import re
import secrets
import ssl
import stat
import time
import zipfile
from pathlib import Path
from urllib.parse import urlsplit

from ..core import sha
from . import readers, registry
from .common import KINDS, decode, digest, mkdir, require, save, sync, sync_dir, wire


def check_wheel(path, pin, *, package=None):
    """Verify the installed package against the approved artifact, not a Git branch name."""
    path = Path(path)
    require(not path.is_symlink() and path.is_file() and sha(path) == digest(pin), "unapproved release archive")
    installed = Path(package) if package else Path(__file__).resolve().parents[1]
    with zipfile.ZipFile(path) as wheel:
        modules = [name for name in wheel.namelist() if name.startswith("creeperman/") and name.endswith(".py")]
        require(
            "creeperman/d140/worker.py" in modules and len(set(modules)) == len(modules),
            "incomplete or ambiguous release",
        )
        require(
            set(modules)
            == {"creeperman/" + p.relative_to(installed).as_posix() for p in installed.rglob("*.py")},
            "unexpected installed modules",
        )
        assets = [n for n in wheel.namelist() if n.startswith("creeperman/") and not n.endswith("/")]
        require(len(set(assets)) == len(assets), "duplicate package asset")
        for name in assets:
            local = installed / name.removeprefix("creeperman/")
            require(
                installed.resolve() in local.resolve().parents
                and not local.is_symlink()
                and local.read_bytes() == wheel.read(name),
                "installed package differs",
            )
        external = [n for n in wheel.namelist() if ".data/data/share/creeperman/" in n and not n.endswith("/")]
        if external:
            from .assets import release_root

            root = release_root().resolve()
            paths = [n.split(".data/data/share/creeperman/", 1)[1] for n in external]
            require(len(set(paths)) == len(paths), "ambiguous shared release assets")
            for name, relative in zip(external, paths):
                local = root / relative
                require(
                    root in local.resolve().parents
                    and not local.is_symlink()
                    and local.is_file()
                    and local.read_bytes() == wheel.read(name),
                    "installed release asset differs",
                )
    if package is None:
        check_runtime(installed)
    return len(modules)


def check_runtime(installed):
    """A matching wheel hash alone cannot find omitted lazy dependencies."""
    from importlib import import_module

    modules = ("cloud", "custodian_awards", "catalog_copies", "drum_graph", "edition_awards",
               "directory_bot", "periodical_feedback", "edition_rollout", "portfolio_runtime",
               "annual_service", "operations", "series_yield", "publisher_directories",
               "worker", "native", "local", "direct", "replay")
    for name in modules:
        item = import_module("." + name, __package__)
        require(Path(item.__file__).resolve() == (Path(installed)/"d140"/(name+".py")).resolve(),
                "runtime module outside installed wheel: " + name)
    return modules


def _secret_file(path, token):
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as stream:
        stream.write(token.encode("ascii"))
        sync(stream)
    sync_dir(path.parent)


def issue(profile, pem, folder, *, now=None):
    """This command runs on the trusted provisioner. Worker private TLS keys stay on the worker."""
    require("PRIVATE KEY" not in pem, "supply only the public certificate")
    worker, reader = secrets.token_urlsafe(48), secrets.token_urlsafe(48)
    require(
        set(profile) == registry.FIELDS - {"worker_token_sha256", "reader_token_sha256", "reader_cert_sha256"}
        and profile["data_kind"] in KINDS,
        "unexpected provisioner profile",
    )
    record = dict(
        profile,
        reader_cert_sha256=readers.certificate(pem),
        worker_token_sha256=registry.secret_hash(worker),
        reader_token_sha256=registry.secret_hash(reader),
    )
    registry.validate(
        record, profile["data_kind"], [profile["release_sha256"]], now if now is not None else time.time()
    )
    node = record["node_id"]
    folder = Path(folder)
    folder.mkdir(mode=0o700, parents=True, exist_ok=False)
    private = mkdir(folder / "worker")
    _secret_file(private / "worker.token", worker)
    _secret_file(private / "reader.token", reader)
    save(private / "deployment.json", record)
    save(private / "storage.json", {k: record[k] for k in registry.BINDING})
    save(folder / "frontier.json", record)
    save(
        folder / "reader.json",
        {
            "binding": {k: record[k] for k in registry.PUBLIC if k != "expires_at"},
            "token": reader,
            "certificate": pem,
        },
    )
    return {"node_id": node, "release_sha256": record["release_sha256"], "expires_at": record["expires_at"]}


def install_reader(node, packet):
    require(node.role == "consumer" and node.values.get("reader_directory"), "reader directory not enabled")
    projection = packet["binding"]
    key = projection["node_id"]
    require(key not in node.values.get("readers", {}), "static reader cannot be overridden")
    readers.resolve(dict(projection, expires_at=1), packet, key, node.kind, 0, node.limits)
    target = readers.name(node.path(node.values["reader_directory"]), key)
    if target.exists():
        require(not target.is_symlink(), "unexpected reader symlink")
        current = decode(target.read_bytes())["binding"]
        require(
            all(
                current[k] == projection[k]
                for k in ("reader_identity", "node_id", "storage_identity", "instance_id", "data_kind")
            ),
            "cannot reassign a reader",
        )
    save(target, packet, replace=True)
    return {"node_id": key, "installed": True}


def check_volume(root, device):
    # The marker is meaningful only when the actual mount matches its approved GCE disk.
    require(
        re.fullmatch("/dev/disk/by-id/google-[a-z0-9][a-z0-9-]*", device),
        "expected the approved Linux device identity",
    )
    expected = Path(device).stat()
    require(
        stat.S_ISBLK(expected.st_mode) and expected.st_rdev == root.stat().st_dev,
        "outbox mount does not match the registered persistent disk",
    )


def check_worker(node):
    cfg, settings = node.values, node.values["deployment"]
    required = {"record", "wheel", "storage_marker"}
    require(
        node.role == "worker" and required <= settings.keys() <= required | {"device"},
        "invalid deployment configuration",
    )
    record = decode(node.path(settings["record"]).read_bytes())
    pin = record["release_sha256"]
    registry.validate(record, node.kind, [pin], time.time())
    require(
        record["node_id"] == cfg["node_id"] and set(cfg["capabilities"]) == set(record["capabilities"]),
        "wrong worker identity or adapters",
    )
    marker = node.path(settings["storage_marker"])
    require(
        marker.is_file()
        and decode(marker.read_bytes()) == {k: record[k] for k in registry.BINDING}
        and marker.parent in node.root.parents,
        "missing persistent volume marker",
    )
    require(node.root.exists() and node.root.stat().st_dev == marker.stat().st_dev, "outbox on another volume")
    if record["provisioning"] == "spot" and record["cloud"] == "gcp" and node.kind == "recorded":
        require("device" in settings, "GCP Spot requires a persistent device check")
    if "device" in settings:
        check_volume(node.root, settings["device"])
    listen, control = cfg["listen"], cfg["control"]
    require(
        listen["host"] == record["address"]
        and listen["port"] == record["port"]
        and set(listen["token_files"]) == {record["reader_identity"]},
        "unexpected listener",
    )
    require(
        readers.certificate(node.secret(listen["cert_file"])) == record["reader_cert_sha256"],
        "changed reader certificate",
    )
    url = urlsplit(control["origin"])
    require(
        control.get("ca_file") and url.scheme == "https" and registry.address(url.hostname),
        "explicit Tailnet control trust required",
    )
    for path, label in (
        (control["token_file"], "worker"),
        (next(iter(listen["token_files"].values())), "reader"),
    ):
        require(
            registry.secret_hash(node.secret(path)) == record[label + "_token_sha256"], "credential mismatch"
        )
    check_wheel(node.path(settings["wheel"]), pin)
    return pin


def verify_reader_certificate(listener, certificate, key, address):
    """Exercise the exact reader handshake, including IP SAN and expiry, without any network I/O."""
    listener.load_cert_chain(certificate, key)
    client = ssl.create_default_context(cafile=certificate)
    to_worker, to_client = ssl.MemoryBIO(), ssl.MemoryBIO()
    server = listener.wrap_bio(to_worker, to_client, server_side=True)
    peer = client.wrap_bio(to_client, to_worker, server_hostname=address)
    pending = [peer, server]
    while pending:
        for side in tuple(pending):
            try:
                side.do_handshake()
                pending.remove(side)
            except ssl.SSLWantReadError:
                pass
        require(not pending or to_worker.pending or to_client.pending, "incomplete TLS handshake")


def apply(node, args):
    if args.action == "install-reader":
        return install_reader(node, decode(args.packet.read_bytes()))
    if args.action == "verify-worker":
        from .worker import Worker

        pin = node.release
        require(pin and node.role == "worker", "a deployment record is required")
        listener = node.values["listen"]
        tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        tls.minimum_version = ssl.TLSVersion.TLSv1_2
        verify_reader_certificate(
            tls, node.path(listener["cert_file"]), node.path(listener["key_file"]), listener["host"]
        )
        capabilities = node.values["capabilities"]
        worker = Worker(
            node.outbox(),
            node.client(node.values["control"]),
            capabilities=capabilities,
            limits=node.limits,
            ocr_labels=node.path(node.values["ocr_labels"]) if node.values.get("ocr_labels") else None,
            release=pin,
        )
        require(worker.capabilities == set(capabilities), "missing one or more registered adapters")
        return {
            "node_id": node.values["node_id"],
            "release_sha256": pin,
            "adapters": sorted(worker.capabilities),
            "reader_tls": "verified_offline",
            "outbox": worker.box.capacity(),
        }
    frontier = node.frontier()
    if args.action == "enroll":
        record = decode(args.record.read_bytes())
        name = record["node_id"]
        reserved = {registry.secret_hash(node.secret(p)) for p in node.values["listen"]["token_files"].values()}
        require(
            reserved.isdisjoint((record["worker_token_sha256"], record["reader_token_sha256"])),
            "credential collision with static role",
        )
    else:
        record, name = None, args.node
    state = {"enroll": "active", "drain": "draining", "revoke": "revoked"}[args.action]
    generation = registry.change(frontier, name, args.expected, record=record, state=state)
    return {"node_id": name, "generation": generation, "state": state}


def main(argv=None):
    from .cli import Node

    args = argparse.ArgumentParser(description=__doc__)
    commands = args.add_subparsers(dest="action", required=True)
    issue_cmd = commands.add_parser("issue")
    for key in ("profile", "certificate", "output"):
        issue_cmd.add_argument(key, type=Path)
    for action in ("enroll", "drain", "revoke", "install-reader", "verify-worker"):
        sub = commands.add_parser(action)
        sub.add_argument("--config", type=Path, required=True)
        if action == "install-reader":
            sub.add_argument("packet", type=Path)
        elif action != "verify-worker":
            sub.add_argument("--expected", type=int, required=True)
            if action == "enroll":
                sub.add_argument("record", type=Path)
            else:
                sub.add_argument("node")
    opts = args.parse_args(argv)
    if opts.action == "issue":
        result = issue(decode(opts.profile.read_bytes()), opts.certificate.read_text("ascii"), opts.output)
    else:
        result = apply(Node(opts.config), opts)
    print(wire(result).decode())


if __name__ == "__main__":
    main()
