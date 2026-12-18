"""Inventory, snapshot and stage a stopped Hub authority without starting services.

Bundles are private operational artifacts. Paths are preserved because committed
queue/review records contain absolute paths; this tool never rebases those facts.
"""
import argparse
from copy import deepcopy
from contextlib import ExitStack, closing
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import tempfile
import time
from urllib.parse import urlsplit


SCHEMA = "creeperman-hub-migration-v1"
SQLITE = b"SQLite format 3\x00"


def _sync_directory(path):
    if os.name == "nt":
        return
    descriptor = os.open(path, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _json(path, value):
    with Path(path).open("x", encoding="utf-8") as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)
        stream.write("\n"); stream.flush(); os.fsync(stream.fileno())
    os.chmod(path, 0o600)
    _sync_directory(Path(path).parent)


def _digest(path):
    value = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            value.update(block)
    return value.hexdigest()


def _sqlite(path):
    with Path(path).open("rb") as stream:
        return stream.read(16) == SQLITE


def inventory(config_path):
    """List runtime-bound data, immutable assets and custody dependencies."""
    config_path = Path(config_path).resolve(strict=True)
    config = json.loads(config_path.read_bytes())
    if not isinstance(config.get("source_hub"), dict):
        raise ValueError("node config must identify its source_hub")
    # node_supervisor resolves a relative top-level state against its process
    # cwd, while child settings use the config directory. Make that input exact.
    if not Path(config["state"]).is_absolute():
        raise ValueError("use the deployed absolute state path in the inventory config")
    base, state = config_path.parent, Path(config["state"])
    hub = config["source_hub"]
    settlement = config.get("source_settlement") or {}
    evidence = config.get("source_evidence") or {}
    roots, custody, optional = {}, [], []

    def local(value):
        return (base / value).resolve()

    def add(label, value, required=True):
        if not value:
            return
        path = local(value)
        if not required and not path.exists():
            optional.append({"label": label, "path": str(path)})
            return
        roots[label] = {"path": str(path), "mode": "copy", "exists": path.exists()}

    add("config", str(config_path))
    add("source_db", config.get("source_db", str(state / "source-frontier.sqlite")))
    add("hub_state", hub.get("state", str(state / "source-hub")))
    token = hub.get("token_file") or (config.get("optical_hub") or {}).get("token_file")
    if not token:
        raise ValueError("source_hub token_file is required")
    add("hub_token", token)
    for block_name, options in (("settlement", settlement), ("evidence", evidence)):
        if config.get("source_" + block_name) is not None and options.get("enabled", True):
            add(block_name + "_state", options.get("state", str(state / ("source-" + block_name))), False)
        for key in ("audit", "model", "baseline", "baseline_index", "reviewed_pointer",
                    "capture_state", "queue_state", "exact_capture_intent"):
            add(block_name + "_" + key, options.get(key))
    for key in ("audit", "model", "baseline", "baseline_index", "reviewed_pointer", "optical_config"):
        add(key, config.get(key))
    if not config.get("baseline_index"):
        add("default_baseline_index", str(state / "baseline-index"), False)
    if config.get("optical_config") or config.get("optical_hub") is not None:
        add("optical_db", config.get("optical_db", str(state / "optical-frontier.sqlite")))
    for block_name, keys in (
            ("source_discovery", ("seeds", "catalog_epoch_feed", "reviewed_decisions", "reviewed_store", "reviewed_catalog")),
            ("source_pages", ("scopes", "policy")),
            ("source_hub", ("replica_inbox", "replica_store", "replica_out", "replica_config")),
            ("replica_hub", ("directory", "state", "out"))):
        for key in keys:
            add(block_name + "_" + key, (config.get(block_name) or {}).get(key))
    add("review_tlds", ((config.get("source_review") or {}).get("tlds") or {}).get("path"))
    # Include current and retained publications without accidentally selecting
    # an entire supervisor/worker directory when the pointer lives beside it.
    for label, entry in list(roots.items()):
        if label.endswith("reviewed_pointer"):
            pointer_path = Path(entry["path"])
            if pointer_path.is_file():
                pointer = json.loads(pointer_path.read_bytes())
                add(label + "_ledger", str(pointer_path.parent / pointer["ledger"]))
                for number, publication in enumerate(sorted({*pointer_path.parent.glob("reviewed-*.jsonl"),
                                                              *pointer_path.parent.glob("reviewed-delta-*.json")})):
                    add(label + "_publication_" + str(number), str(publication))
    for root in hub.get("original_cache_roots", []):
        custody.append(str(local(root)))
    worker = config.get("source_worker")
    if isinstance(worker, dict):
        custody.append(str(local(worker.get("state", str(state / "source-worker"))) / "objects"))
    writers = ["source-hub"]
    for key, role in (("source_discovery", "catalog"), ("source_pages", "pages"),
                      ("optical_config", "optical"), ("optical_hub", "optical-hub"),
                      ("source_settlement", "source-settlement"), ("source_evidence", "source-evidence"),
                      ("replica_hub", "replica-hub")):
        value = config.get(key)
        if value is not None and (not isinstance(value, dict) or value.get("enabled", True)):
            writers.append(role)
    return {"schema": SCHEMA, "source_config_sha256": _digest(config_path), "roots": roots,
            "writer_roles": writers, "supervisor_state": str(state),
            "additional_writers": ["D122 bridge ACK", "manual import/maintenance/settlement processes"],
            "custody_roots": sorted(set(custody)), "absent_optional_state": optional,
            "path_policy": "preserve_absolute_paths",
            "review_required": ["nested referenced configuration assets", "publication sidecars outside pointer tree",
                                "local original custody", "destination path collisions", "unique writer cutover"],
            "instructions": "Review roots; add missing dependencies. Immutable non-SQLite assets may use mode=existing."}


def target_config(config_path, destination, *, supervisor_state, hub_host, python=None, release_root=None):
    """Write an inactive controller config, preserving the old authority paths.

    Keeping the config beside its source preserves relative nested references.
    Only the supervisor's process/log directory changes; no data is created.
    """
    from .local_node import runtime_plan

    config_path = Path(config_path).resolve(strict=True)
    destination = Path(destination).resolve()
    if destination.parent != config_path.parent:
        raise ValueError("target config must remain in the original config directory")
    if destination.exists():
        raise FileExistsError(destination)
    original = json.loads(config_path.read_bytes())
    if not isinstance(original.get("source_hub"), dict) or original.get("runtime") not in ("crawler", "optical"):
        raise ValueError("target config requires a configured crawler/optical source_hub")
    if not Path(original["state"]).is_absolute() or not Path(supervisor_state).is_absolute():
        raise ValueError("source and target supervisor states must be absolute")
    if original.get("replica_hub") is not None:
        raise ValueError("standalone replica_hub binds its journal to top-level state; prepare its separate review config first")
    ipaddress.ip_address(hub_host)  # Require an explicit, locally verified target bind address.
    base, old_state = config_path.parent, Path(original["state"]).resolve()
    management = Path(supervisor_state).resolve()
    target = deepcopy(original)
    pinned = {}

    def pin(values, name, default, label):
        value = str((base / values.get(name, default)).resolve())
        values[name] = value
        pinned[label] = value
        return value

    source_db = pin(target, "source_db", str(old_state / "source-frontier.sqlite"), "source_db")
    pin(target, "optical_db", str(old_state / "optical-frontier.sqlite"), "optical_db")
    pin(target, "baseline_index", str(old_state / "baseline-index"), "baseline_index")
    hub = target["source_hub"]
    hub_state = pin(hub, "state", str(old_state / "source-hub"), "source_hub.state")
    hub["host"] = hub_host
    for name in ("source_settlement", "source_evidence"):
        options = target.get(name)
        if options is None:
            continue
        if not isinstance(options, dict):
            raise ValueError(name + " must be an object")
        pin(options, "state", str(old_state / name.replace("_", "-")), name + ".state")
        if name == "source_settlement":
            pin(options, "queue_state", hub_state, name + ".queue_state")
    # Embedded replica admission includes top-level state in its journal key
    # and uses state/store. Keep its unchanged review config, not this new one.
    if hub.get("replica_inbox") and not hub.get("replica_receive_only"):
        pin(hub, "replica_config", str(config_path), "source_hub.replica_config")
    worker = original.get("source_worker")
    custody = [str((base / path).resolve()) for path in hub.get("original_cache_roots", [])]
    if isinstance(worker, dict):
        custody.append(str((base / worker.get("state", str(old_state / "source-worker"))).resolve() / "objects"))
    for path in [old_state, *(Path(value) for value in pinned.values()), *(Path(value) for value in custody)]:
        if management == path or management.is_relative_to(path) or path.is_relative_to(management):
            raise ValueError("target supervisor state must be separate from authority and custody paths")
    if management.exists() and (not management.is_dir() or any(management.iterdir())):
        raise ValueError("target supervisor state must be a new or empty independent directory")
    target.update(state=str(management), node_role="controller")
    removed = [key for key in ("source_worker", "optical_worker", "replica_worker", "replica_workers") if key in target]
    for key in removed:
        target.pop(key)
    # source_worker runs even on a controller; role alone does not disable it.
    releases = target.get("component_release_roots", {})
    if not isinstance(releases, dict):
        raise ValueError("component_release_roots must be an object")
    removed_releases = [key for key in releases if key in ("source-consumer", "optical-consumer")
                        or key.startswith("replica-") and key != "replica-hub"]
    target["component_release_roots"] = {key: value for key, value in releases.items() if key not in removed_releases}
    if python is not None:
        if not Path(python).is_absolute():
            raise ValueError("target python executable must be an absolute path")
        target["python"] = str(python)
    if release_root is not None:
        release = str(Path(release_root).resolve(strict=True))
        if isinstance(target.get("source_discovery"), dict):
            target["source_discovery"]["catalog_release_root"] = release
        # Obtain the surviving roles before replacing their explicit packages.
        target["component_release_roots"] = {}
        roles = runtime_plan(target, destination)["components"]
        target["component_release_roots"] = {item["role"]: release for item in roles}
    runtime = runtime_plan(target, destination)
    components = {item["role"]: item for item in runtime["components"]}
    if "source-consumer" in components or any("--worker-id" in item["argv"] for item in components.values()):
        raise ValueError("target authority must not start a worker")
    expected = {"source-hub": {"--source-db": source_db, "--state": hub_state}}
    if "source-settlement" in components:
        expected["source-settlement"] = {"--source-db": source_db, "--queue-state": target["source_settlement"]["queue_state"]}
    if "source-evidence" in components:
        expected["source-evidence"] = {"--source-db": source_db, "--queue-state": hub_state}
    for role, paths in expected.items():
        argv = components[role]["argv"]
        for flag, value in paths.items():
            if flag not in argv or argv[argv.index(flag) + 1] != value:
                raise ValueError("runtime plan changed an authoritative path: " + role + " " + flag)
    _json(destination, target)
    return {"config": str(destination), "source_config_sha256": _digest(config_path),
            "supervisor_state": str(management), "pinned_authority_paths": pinned,
            "removed_worker_settings": removed, "removed_worker_release_roots": removed_releases,
            "custody_review_required": sorted(set(custody)), "runtime_plan": runtime,
            "activation": "not_performed"}


def _files(plan):
    if plan.get("schema") != SCHEMA or plan.get("path_policy") != "preserve_absolute_paths":
        raise ValueError("unsupported migration plan")
    found = {}
    for entry in plan["roots"].values():
        path = Path(entry["path"])
        if not path.is_absolute() or path.is_symlink() or not path.exists():
            raise ValueError("migration root must be an existing absolute regular path: " + str(path))
        mode = entry.get("mode", "copy")
        if mode not in ("copy", "existing"):
            raise ValueError("root mode must be copy or existing")
        for value in plan.get("custody_roots", []):
            custody = Path(value)
            if not custody.is_absolute():
                raise ValueError("custody root must be absolute")
            if path == custody or path.is_relative_to(custody) or custody.is_relative_to(path):
                raise ValueError("migration root overlaps worker custody; split the selected roots: " + str(path))
        items = [path] if path.is_file() else sorted(path.rglob("*"))
        for item in items:
            if item.is_symlink():
                raise ValueError("inventory symlink targets explicitly: " + str(item))
            if item.is_dir():
                continue
            if not item.is_file():
                raise ValueError("special file in migration state: " + str(item))
            prior = found.setdefault(item, mode)
            if prior != mode:
                raise ValueError("overlapping roots disagree on copy mode")
    # Check the shorter database name first, even across overlapping roots.
    # Windows can deny raw reads of SQLite's locked shared-memory file.
    databases = set()
    for path in sorted(found, key=lambda item: len(item.name)):
        name, _, suffix = path.name.rpartition("-")
        if name and suffix in ("wal", "shm", "journal") and path.with_name(name) in databases:
            del found[path]  # backup() includes committed WAL content.
        elif _sqlite(path):
            databases.add(path)
    if any(found[path] != "copy" for path in databases):
        raise ValueError("SQLite state must be snapshotted; mode=existing is only for immutable assets")
    return found, databases


def _signature(files):
    return {str(path): (path.stat().st_size, path.stat().st_mtime_ns) for path in files}


def snapshot(plan, destination, *, writers_stopped, dependencies_reviewed):
    """Fence selected DB writers and copy a stopped, reviewed authority set.

    The explicit attestations cover non-SQLite files and independent writers;
    acquiring database locks does not stop a supervisor or a remote bridge.
    """
    if not writers_stopped or not dependencies_reviewed:
        raise ValueError("snapshot requires stopped writers and reviewed dependency inventory")
    destination = Path(destination).resolve()
    if destination.exists():
        raise FileExistsError(destination)
    files, databases = _files(plan)
    if any(destination == path or destination.is_relative_to(path) for path in map(lambda r: Path(r["path"]), plan["roots"].values())):
        raise ValueError("bundle must be outside the inventoried roots")
    before = _signature(files)
    destination.parent.mkdir(parents=True, exist_ok=True)
    stage = Path(tempfile.mkdtemp(prefix=".hub-migration-", dir=destination.parent))
    os.chmod(stage, 0o700)
    manifest = {"schema": SCHEMA, "created_epoch": time.time(), "plan": plan, "files": [],
                "writers_stopped": writers_stopped, "dependencies_reviewed": dependencies_reviewed,
                "activation": "not_performed", "path_policy": "preserve_absolute_paths"}
    try:
        with ExitStack() as stack:
            # All guards remain held until all backups and sidecars are done.
            # Backups read through separate connections: backup from a source
            # connection holding a write transaction can stall.
            for path in sorted(databases):
                guard = stack.enter_context(closing(sqlite3.connect(path.as_uri() + "?mode=rw", uri=True, timeout=2)))
                guard.execute("BEGIN IMMEDIATE")
                stack.callback(guard.rollback)
            for number, (path, mode) in enumerate(sorted(files.items())):
                record = {"path": str(path), "mode": mode, "kind": "sqlite" if path in databases else "file"}
                if mode == "copy":
                    relative = "objects/" + str(number)
                    target = stage / relative
                    target.parent.mkdir(exist_ok=True)
                    if path in databases:
                        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as source, closing(sqlite3.connect(target)) as output:
                            source.backup(output, pages=256, sleep=.01)
                            if output.execute("PRAGMA quick_check").fetchall() != [("ok",)]:
                                raise ValueError("snapshot database integrity check failed")
                    else:
                        shutil.copyfile(path, target)
                    os.chmod(target, 0o600)
                    with target.open("r+b") as stream:
                        os.fsync(stream.fileno())
                    record.update(object=relative, bytes=target.stat().st_size, sha256=_digest(target))
                else:
                    record.update(bytes=path.stat().st_size, sha256=_digest(path))
                manifest["files"].append(record)
            after_files, _ = _files(plan)
            if _signature(after_files) != before:
                raise ValueError("selected files changed while snapshotting; stop all writers and retry")
        _json(stage / "manifest.json", manifest)
        if (stage / "objects").is_dir():
            _sync_directory(stage / "objects")
        verify(stage)
        stage.rename(destination)
        _sync_directory(destination.parent)
        return {"bundle": str(destination), "files": len(files), "databases": len(databases), "activation": "not_performed"}
    except BaseException:
        shutil.rmtree(stage)
        raise


def _manifest(bundle):
    bundle = Path(bundle).resolve(strict=True)
    manifest = json.loads((bundle / "manifest.json").read_bytes())
    if manifest.get("schema") != SCHEMA:
        raise ValueError("unsupported migration bundle")
    seen = set()
    for row in manifest["files"]:
        path = Path(row["path"])
        if row.get("mode") not in ("copy", "existing") or row.get("kind") not in ("file", "sqlite"):
            raise ValueError("unsupported migration file kind or mode")
        if not path.is_absolute() or ".." in path.parts or str(path) in seen:
            raise ValueError("invalid or duplicate destination path")
        seen.add(str(path))
        if row["mode"] == "copy":
            part = Path(row["object"])
            if part.is_absolute() or ".." in part.parts or not (bundle / part).resolve().is_relative_to(bundle):
                raise ValueError("invalid bundle object path")
    return bundle, manifest


def verify(bundle, *, installed_root=None):
    bundle, manifest = _manifest(bundle)
    count, external = 0, 0
    for row in manifest["files"]:
        if installed_root is not None:
            target = Path(installed_root).resolve() / Path(row["path"]).relative_to(Path(row["path"]).anchor)
        elif row["mode"] == "copy":
            target = bundle / row["object"]
        else:
            external += 1
            continue
        if target.is_symlink() or not target.is_file() or target.stat().st_size != row["bytes"] or _digest(target) != row["sha256"]:
            raise ValueError("migration file identity mismatch: " + row["path"])
        if row["kind"] == "sqlite":
            with closing(sqlite3.connect(target.resolve().as_uri() + "?mode=ro", uri=True)) as db:
                if db.execute("PRAGMA quick_check").fetchall() != [("ok",)]:
                    raise ValueError("migration database integrity mismatch")
        count += 1
    return {"verified_files": count, "external_assets_pending": external, "activation": "not_performed"}


def stage(bundle, destination):
    """Create a new filesystem mirror; never overwrite live destination paths."""
    verify(bundle)
    bundle, manifest = _manifest(bundle)
    destination = Path(destination).resolve()
    destination.mkdir(mode=0o700, parents=True, exist_ok=False)
    try:
        for row in manifest["files"]:
            if row["mode"] != "copy":
                continue
            target = destination / Path(row["path"]).relative_to(Path(row["path"]).anchor)
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(bundle / row["object"], target)
            os.chmod(target, 0o600)
            with target.open("r+b") as stream:
                os.fsync(stream.fileno())
        for directory in sorted((path for path in destination.rglob("*") if path.is_dir()),
                                key=lambda path: len(path.parts), reverse=True):
            _sync_directory(directory)
        _sync_directory(destination)
        _sync_directory(destination.parent)
        return {"stage_root": str(destination), "activation": "not_performed",
                "existing_assets": sum(row["mode"] == "existing" for row in manifest["files"])}
    except BaseException:
        shutil.rmtree(destination)
        raise


def proxy_units(listen_url, target_url, executable, destination, *, additional_listen_urls=()):
    """Render a TCP forwarder while preserving each Worker's exact Hub URL."""
    endpoints = []
    listens = list(dict.fromkeys([listen_url, *additional_listen_urls]))
    for index, value in enumerate([*listens, target_url]):
        if any(character.isspace() or character == "%" for character in value):
            raise ValueError("proxy endpoint contains unsupported characters")
        parsed = urlsplit(value)
        if (parsed.scheme != "http" or not parsed.hostname or parsed.port is None
                or parsed.username or parsed.password or parsed.path not in ("", "/")
                or parsed.query or parsed.fragment):
            raise ValueError("proxy endpoints require plain HTTP host and explicit port")
        host = parsed.hostname
        try:
            address = ipaddress.ip_address(host)
            host = "[" + str(address) + "]" if address.version == 6 else str(address)
        except ValueError:
            if index < len(listens) or not re.fullmatch(r"[A-Za-z0-9.-]+", host):
                raise ValueError("listen endpoint needs a literal IP; target needs a hostname or IP")
        endpoints.append(host + ":" + str(parsed.port))
    if endpoints[-1] in endpoints[:-1]:
        raise ValueError("proxy would forward to itself")
    executable = str(executable)
    if not executable.startswith("/") or not re.fullmatch(r"[A-Za-z0-9_./-]+", executable):
        raise ValueError("use the verified absolute systemd-socket-proxyd executable path")
    destination = Path(destination).resolve()
    destination.mkdir(mode=0o700, parents=True, exist_ok=False)
    socket = ("[Unit]\nDescription=Creeperman stable Hub endpoint\n\n[Socket]\n"
              + "".join("ListenStream=" + endpoint + "\n" for endpoint in dict.fromkeys(endpoints[:-1]))
              + "Accept=no\nNoDelay=true\nFreeBind=yes\n\n"
              "[Install]\nWantedBy=sockets.target\n")
    service = ("[Unit]\nDescription=Creeperman TCP forwarding to the sole GCP Hub\n"
               "Requires=creeperman-hub-forward.socket\n"
               "Wants=network-online.target\nAfter=network-online.target creeperman-hub-forward.socket\n\n"
               "[Service]\nType=notify\nExecStart=" + executable + " " + endpoints[-1] + "\n"
               "Restart=on-failure\nNoNewPrivileges=yes\nPrivateTmp=yes\nDynamicUser=yes\n")
    for name, content in (("creeperman-hub-forward.socket", socket), ("creeperman-hub-forward.service", service)):
        (destination / name).write_text(content, encoding="utf-8", newline="\n")
        os.chmod(destination / name, 0o600)
    return {"units": str(destination), "activation": "not_performed", "worker_hub_url": listen_url,
            "listen_urls": listens}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    command = commands.add_parser("inventory")
    command.add_argument("--config", required=True, type=Path)
    command.add_argument("--out", required=True, type=Path)
    command = commands.add_parser("snapshot")
    command.add_argument("--plan", required=True, type=Path)
    command.add_argument("--out", required=True, type=Path)
    command.add_argument("--writers-stopped", action="store_true")
    command.add_argument("--dependencies-reviewed", action="store_true")
    command = commands.add_parser("target-config")
    command.add_argument("--config", required=True, type=Path)
    command.add_argument("--out", required=True, type=Path)
    command.add_argument("--supervisor-state", required=True, type=Path)
    command.add_argument("--hub-host", required=True)
    command.add_argument("--python", type=Path)
    command.add_argument("--release-root", type=Path)
    command.add_argument("--report", required=True, type=Path)
    command = commands.add_parser("verify")
    command.add_argument("--bundle", required=True, type=Path)
    command.add_argument("--installed-root", type=Path)
    command = commands.add_parser("stage")
    command.add_argument("--bundle", required=True, type=Path)
    command.add_argument("--out", required=True, type=Path)
    command = commands.add_parser("proxy-units")
    command.add_argument("--listen-url", required=True)
    command.add_argument("--additional-listen-url", action="append", default=[])
    command.add_argument("--target-url", required=True)
    command.add_argument("--executable", required=True)
    command.add_argument("--out", required=True, type=Path)
    args = parser.parse_args(argv)
    if args.command == "inventory":
        report = inventory(args.config); _json(args.out, report)
        result = {"plan": str(args.out), "roots": len(report["roots"]), "review_required": report["review_required"]}
    elif args.command == "target-config":
        result = target_config(args.config, args.out, supervisor_state=args.supervisor_state,
                               hub_host=args.hub_host, python=args.python, release_root=args.release_root)
        _json(args.report, result)
        result = {"config": result["config"], "report": str(args.report), "activation": "not_performed"}
    elif args.command == "snapshot":
        result = snapshot(json.loads(args.plan.read_bytes()), args.out, writers_stopped=args.writers_stopped,
                          dependencies_reviewed=args.dependencies_reviewed)
    elif args.command == "verify":
        result = verify(args.bundle, installed_root=args.installed_root)
    elif args.command == "stage":
        result = stage(args.bundle, args.out)
    else:
        result = proxy_units(args.listen_url, args.target_url, args.executable, args.out,
                             additional_listen_urls=args.additional_listen_url)
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
