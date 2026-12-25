"""Start, inspect and drain the configured crawler services on Linux or Windows."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import uuid

from .locking import CollectorBusy, collector_lock
from .process_state import child_processes, process_identity, process_running


# Keep handles of children started by this foreground supervisor. Other
# processes may perform a rolling restart, so poll even on a healthy status.
_children = {}


def _reap_children():
    for pid, child in list(_children.items()):
        if child.poll() is not None:
            del _children[pid]


class StartupIncomplete(RuntimeError):
    """A component is not ready; healthy sibling processes remain available."""

    def __init__(self, report, roles, errors, diagnostics=None):
        diagnostics = diagnostics or {}
        details = []
        for role in roles:
            entry = diagnostics.get(role, {})
            tail = entry.get("stderr_tail", "").strip().splitlines()
            reason = tail[-1][:512] if tail else errors.get(role)
            if reason:
                details.append(f"{role}: {reason}")
        message = "node startup incomplete; inspect component logs: " + ", ".join(roles)
        super().__init__(message + ("; " + "; ".join(details) if details else ""))
        self.report = {**report, "startup_errors": errors, "startup_diagnostics": diagnostics}


def _read(path):
    try:
        return json.loads(path.read_text(encoding="utf-8-sig"))
    except (OSError, ValueError):
        return None


def _fingerprint(plan):
    digest = hashlib.sha256(json.dumps(plan, sort_keys=True).encode())
    # Restart old code even when the configuration JSON did not change.
    roots = {Path(__file__).parent}
    roots.update(Path(component["release_root"]) / "src" / "creeperman" for component in plan["components"]
                 if component.get("release_root"))
    for root in sorted(roots):
        for path in sorted(root.glob("*.py")):
            digest.update(path.name.encode())
            digest.update(path.read_bytes())
    inputs, seeds = {}, set()
    for component in plan["components"]:
        args = component["argv"]
        for flag in ("--config", "--seeds", "--research-seeds", "--scopes", "--policy"):
            if flag in args:
                path = Path(args[args.index(flag) + 1]).resolve()
                if path not in inputs:
                    inputs[path] = path.read_bytes()
                    digest.update(inputs[path])
                if flag in ("--seeds", "--research-seeds"):
                    seeds.add(path)
                elif flag == "--config":
                    research = json.loads(inputs[path]).get("research_seeds")
                    if research:
                        seeds.add((path.parent / research).resolve())
    if seeds:
        from .core import canonical
        from .source_research_assets import load
        for path in sorted(seeds):
            if path not in inputs:
                inputs[path] = path.read_bytes()
                digest.update(inputs[path])
            digest.update(canonical(load(path, json.loads(inputs[path]))))
    return digest.hexdigest()


def _runtime_record(state, role):
    record = _read(state / f"{role}.process.json")
    if not record or not record.get("instance"):
        return record
    heartbeat = _read(state / f"{role}-{record['instance']}.heartbeat.json")
    pid = heartbeat.get("pid") if heartbeat else None
    if pid is None or pid == record.get("pid"):
        return record
    identity = process_identity(pid)
    # Windows venv launchers may run the base interpreter as a direct child.
    if identity and pid in child_processes(record["pid"]):
        from .optical_watch import publish
        record = {**record, **identity}
        publish(state / f"{role}.process.json", record)
    return record


def _stop(state, roles, timeout):
    pending = []
    for role in roles:
        record = _runtime_record(state, role)
        if record and process_running(record):
            # A unique stop file is harmless if the process exits during inspection.
            (state / f"stop-{role}-{record['instance']}").touch()
            pending.append((role, record))
    deadline = time.monotonic() + timeout
    while pending and time.monotonic() < deadline:
        pending = [(role, record) for role, record in pending if process_running(record)]
        if pending:
            time.sleep(.1)
    if pending:
        raise RuntimeError("services still draining: " + ", ".join(role for role, _ in pending))


def _environment(component):
    root = (Path(component["release_root"]).resolve(strict=True) if component.get("release_root")
            else Path(__file__).resolve().parents[2])
    env = os.environ.copy()
    env["PYTHONPATH"] = str(root / "src") + os.pathsep + env.get("PYTHONPATH", "")
    return root, env


def _launch(component, state, fingerprint):
    from .optical_watch import publish
    role, instance = component["role"], uuid.uuid4().hex
    log = state / f"{role}-{instance}"
    argv = [*component["argv"], "--stop-file", str(state / f"stop-{role}-{instance}"),
            "--heartbeat", str(state / f"{role}-{instance}.heartbeat.json")]
    root, env = _environment(component)
    options = {"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP | subprocess.DETACHED_PROCESS} if os.name == "nt" else {"start_new_session": True}
    with Path(str(log) + ".out.log").open("ab") as stdout, Path(str(log) + ".err.log").open("ab") as stderr:
        process = subprocess.Popen(argv, cwd=root, env=env, stdin=subprocess.DEVNULL,
                                   stdout=stdout, stderr=stderr, **options)
    deadline = time.monotonic() + 5
    identity = process_identity(process.pid)
    _children[process.pid] = process
    while identity is None and process.poll() is None and time.monotonic() < deadline:
        time.sleep(.05)
        identity = process_identity(process.pid)
    if identity is None:
        raise RuntimeError(f"{role} exited during startup; inspect {log}.err.log")
    record = {**identity, "instance": instance, "runtime_sha256": fingerprint, "log": str(log),
              "release_root": str(root)}
    publish(state / f"{role}.process.json", record)
    return record


def _owned_roles(state, selected=()):
    known = {"catalog", "pages", "source-catalog", "source-pages", "optical", "optical-hub",
             "optical-consumer", "source-hub", "source-consumer", "source-settlement", "source-evidence",
             "replica-hub", "replica-consumer"}
    return sorted(set(selected) | {path.name.removesuffix(".process.json")
                  for path in state.glob("*.process.json")
                  if path.name.removesuffix(".process.json") in known or path.name.startswith("replica-")})


def _startup_diagnostics(state, roles, report, attempts):
    """Read only bounded stderr tails, once a startup has actually timed out."""
    result = {}
    for role in roles:
        component = report["components"].get(role, {})
        record = _read(state / f"{role}.process.json") or {}
        entry = {"attempts": attempts.get(role, 0),
                 "process_running": component.get("process_running", False),
                 "service_ready": component.get("service_ready", False),
                 "heartbeat_age_seconds": component.get("heartbeat_age_seconds"),
                 "heartbeat": component.get("heartbeat")}
        log = record.get("log")
        if log:
            path = Path(log + ".err.log")
            entry["stderr_path"] = str(path)
            try:
                with path.open("rb") as stream:
                    stream.seek(0, os.SEEK_END)
                    size = stream.tell()
                    stream.seek(max(0, size - 4096))
                    entry["stderr_tail"] = stream.read(4096).decode("utf-8", errors="replace")
                    entry["stderr_truncated"] = size > 4096
            except OSError as exc:
                entry["stderr_error"] = str(exc)
        result[role] = entry
    return result


def operate(config_path, action, *, timeout=45, role=None):
    from .local_node import runtime_plan, optical_runtime_status
    config_path = Path(config_path).resolve(strict=True)
    config = _read(config_path)
    if not isinstance(config, dict):
        raise ValueError("invalid node configuration")
    if config.get("runtime") not in ("crawler", "optical"):
        raise ValueError("select configure-runtime --runtime crawler before using this supervisor")
    state = Path(config["state"]).resolve()
    state.mkdir(parents=True, exist_ok=True)
    # A removed seed file or invalid new service configuration must not prevent
    # draining processes that are already owned by this state directory.
    if action == "stop":
        with collector_lock(state / "lifecycle", wait=True):
            _stop(state, _owned_roles(state), timeout)
        return {"runtime": config["runtime"], "stopped": True, "state_preserved": str(state)}
    plan = runtime_plan(config, config_path)
    if action == "status":
        return optical_runtime_status(config, config_path)
    with collector_lock(state / "lifecycle", wait=action != "recover"):
        roles = [item["role"] for item in plan["components"]]
        owned = _owned_roles(state, roles)
        if action == "restart-role":
            selected = [item for item in plan["components"] if item["role"] == role]
            if len(selected) != 1:
                raise ValueError("role must name one configured component")
            candidate = selected[0]
            fingerprint = _fingerprint(plan)
            if candidate.get("release_root"):
                root, env = _environment(candidate)
                smoke = subprocess.run([*candidate["argv"][:4], "--help"], cwd=root, env=env,
                                       capture_output=True, timeout=timeout)
                if (smoke.returncode or "--catalog-epoch-feed" in candidate["argv"]
                        and b"--catalog-epoch-feed" not in smoke.stdout):
                    raise ValueError("staged role failed its entry-point preflight")
            _stop(state, [role], timeout)
            deadline = time.monotonic() + timeout
            attempts, errors, retry_at = {}, {}, 0.0
            while True:
                if not process_running(_runtime_record(state, role)) and time.monotonic() >= retry_at:
                    try:
                        _launch(candidate, state, fingerprint)
                        errors.pop(role, None)
                    except (RuntimeError, OSError) as exc:
                        errors[role] = str(exc)
                    attempts[role] = attempts.get(role, 0) + 1
                    retry_at = time.monotonic() + min(8, .25 * 2 ** min(attempts[role] - 1, 5))
                report = optical_runtime_status(config, config_path)
                if report["components"].get(role, {}).get("service_ready", False):
                    return report
                if time.monotonic() >= deadline:
                    raise StartupIncomplete(report, [role], errors, _startup_diagnostics(state, [role], report, attempts))
                time.sleep(.1)
        if action == "restart":
            # Include earlier optical roles after a controller/consumer role change.
            _stop(state, owned, timeout)
        fingerprint = _fingerprint(plan)
        if action != "recover":
            _stop(state, [role for role in owned if role not in roles], timeout)
        for component in plan["components"]:
            role = component["role"]
            record = _runtime_record(state, role)
            if record and process_running(record):
                if action == "recover" or record.get("runtime_sha256") == fingerprint:
                    continue
                _stop(state, [role], timeout)
        deadline = time.monotonic() + timeout
        attempts, retry_at, errors = {}, {}, {}
        while True:
            for component in plan["components"]:
                role = component["role"]
                if process_running(_runtime_record(state, role)) or time.monotonic() < retry_at.get(role, 0):
                    continue
                try:
                    _launch(component, state, fingerprint)
                except (RuntimeError, OSError) as exc:
                    errors[role] = str(exc)
                else:
                    errors.pop(role, None)
                attempts[role] = attempts.get(role, 0) + 1
                retry_at[role] = time.monotonic() + min(8, .25 * 2 ** min(attempts[role] - 1, 5))
            report = optical_runtime_status(config, config_path)
            if report["ready"]:
                return report
            if time.monotonic() >= deadline:
                pending = [role for role in roles if not report["components"].get(role, {}).get("service_ready", False)]
                diagnostics = _startup_diagnostics(state, pending, report, attempts)
                raise StartupIncomplete(report, pending, errors, diagnostics)
            time.sleep(.1)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--timeout", type=float, default=45, help="seconds to wait for startup or draining")
    parser.add_argument("action", choices=("start", "status", "stop", "restart", "restart-role", "run"))
    parser.add_argument("--role", help="configured component for restart-role")
    args = parser.parse_args(argv)
    if (args.action == "restart-role") != bool(args.role):
        parser.error("--role is required only for restart-role")
    if args.timeout <= 0:
        parser.error("timeout must be positive")
    if args.action != "run":
        print(json.dumps(operate(args.config, args.action, timeout=args.timeout, role=args.role), ensure_ascii=False), flush=True)
        return
    # Foreground mode is suitable for systemd / Task Scheduler. Source and worker
    # services own retry policies; this loop replaces an exited process only.
    import signal
    stopping = False
    def stop(signum, frame):
        nonlocal stopping
        stopping = True
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    def start_or_report(action="recover"):
        try:
            report = operate(args.config, action, timeout=args.timeout)
        except StartupIncomplete as exc:
            # One failed component must not interrupt HTTP requests owned by
            # healthy siblings. Keep the degraded state visible and retry only
            # exited processes; no unowned PID is killed to repair a startup.
            report = {**exc.report, "supervisor_error": str(exc)}
        except CollectorBusy:
            return
        except (OSError, ValueError, RuntimeError) as exc:
            report = {"ready": False, "supervisor_error": str(exc)}
        print(json.dumps(report, ensure_ascii=False), flush=True)
    try:
        start_or_report()
        while not stopping:
            _reap_children()
            try:
                report = operate(args.config, "status", timeout=args.timeout)
            except (OSError, ValueError, RuntimeError) as exc:
                print(json.dumps({"ready": False, "supervisor_error": str(exc)}, ensure_ascii=False), flush=True)
            else:
                if not all(row["process_running"] for row in report["components"].values()):
                    start_or_report()
            time.sleep(1)
    finally:
        print(json.dumps(operate(args.config, "stop", timeout=args.timeout), ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
