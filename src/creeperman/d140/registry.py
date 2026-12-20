"""Trusted deployment records. No endpoint, node identity or capability grants via HTTP."""

from __future__ import annotations

import hashlib
import ipaddress

from . import native
from .common import database, decode, digest, identifier, integer, require, seconds, wire

DDL = """
CREATE TABLE IF NOT EXISTS deployments(
 node TEXT PRIMARY KEY, instance TEXT UNIQUE NOT NULL, storage TEXT UNIQUE NOT NULL,
 reader TEXT UNIQUE NOT NULL, generation INTEGER NOT NULL, state TEXT NOT NULL,
 token_hash TEXT UNIQUE NOT NULL, reader_hash TEXT UNIQUE NOT NULL,
 cert_hash TEXT UNIQUE NOT NULL, address TEXT NOT NULL, expires REAL NOT NULL,
 record BLOB NOT NULL);
CREATE UNIQUE INDEX IF NOT EXISTS active_address ON deployments(address) WHERE state!='revoked';
CREATE TABLE IF NOT EXISTS deployment_log(
 node TEXT REFERENCES deployments(node), generation INTEGER, at REAL, state TEXT,
 record BLOB, PRIMARY KEY(node,generation));
CREATE TABLE IF NOT EXISTS deployed_keys(
 digest TEXT PRIMARY KEY, node TEXT, role TEXT, generation INTEGER);
"""
PROFILE = {
    "node_id",
    "instance_id",
    "cloud",
    "region",
    "zone",
    "provisioning",
    "termination_action",
    "memory_total_bytes",
    "memory_reserve_bytes",
    "sustained_vcpu",
    "capabilities",
    "storage_identity",
    "reader_identity",
}
FIELDS = PROFILE | {
    "release_sha256",
    "expires_at",
    "address",
    "port",
    "reader_cert_sha256",
    "worker_token_sha256",
    "reader_token_sha256",
    "data_kind",
}
BINDING = (
    "node_id",
    "instance_id",
    "storage_identity",
    "reader_identity",
    "data_kind",
    "cloud",
    "region",
    "zone",
    "provisioning",
    "termination_action",
)
PUBLIC = (
    "node_id",
    "instance_id",
    "storage_identity",
    "reader_identity",
    "data_kind",
    "address",
    "port",
    "reader_cert_sha256",
    "expires_at",
)
TAILNET = (ipaddress.ip_network("100.64.0.0/10"), ipaddress.ip_network("fd7a:115c:a1e0::/48"))


def address(value):
    require(isinstance(value, str) and "%" not in value, "literal Tailnet address required")
    ip = ipaddress.ip_address(value)
    require(str(ip) == value and any(ip in net for net in TAILNET), "outside Tailnet")
    return value


def secret_hash(value):
    from .transport import _secret

    return hashlib.sha256(_secret(value).encode("ascii")).hexdigest()


def profile(record):
    require(isinstance(record, dict) and PROFILE <= record.keys(), "incomplete deployment")
    for key in BINDING:
        if key != "data_kind":
            identifier(record[key])
    require(record["provisioning"] in ("regular", "spot"), "unknown provisioning type")
    require(
        record["termination_action"] == "STOP"
        or (record["provisioning"] == "regular" and record["termination_action"] == "NONE"),
        "only persistent STOP is supported for Spot",
    )
    integer(record["memory_reserve_bytes"], 0, integer(record["memory_total_bytes"], 1) - 1)
    require(seconds(record["sustained_vcpu"]) > 0, "invalid sustained vCPU")
    caps = record["capabilities"]
    require(
        isinstance(caps, list) and caps and len(caps) == len(set(caps)) and set(caps) <= set(native.FORMATS),
        "invalid deployment capabilities",
    )
    require(record["reader_identity"] != record["node_id"], "independent reader identity required")
    return record


def options(frontier, config):
    config = {} if config is None else config
    require(
        isinstance(config, dict)
        and config.keys()
        <= {
            "profiles",
            "releases",
            "provider_regions",
            "authority_region",
            "memory_bytes",
            "affinity",
            "observe_paths",
        },
        "invalid elastic settings",
    )
    if "authority_region" in config:
        identifier(config["authority_region"])
    require(type(config.get("affinity", False)) is bool, "invalid affinity flag")
    require(type(config.get("observe_paths", False)) is bool, "invalid path observation flag")
    releases = config.get("releases", [])
    require(isinstance(releases, list), "expected release digests")
    for pin in releases:
        digest(pin)
    for name in ("profiles", "provider_regions", "memory_bytes"):
        require(isinstance(config.get(name, {}), dict), "expected policy mapping")
    owners = set(frontier.workers) | {frontier.consumer}
    profiles = config.get("profiles", {})
    for node, record in profiles.items():
        require(
            set(profile(record)) == PROFILE
            and record["node_id"] == node
            and record["provisioning"] == "regular"
            and record["reader_identity"] not in owners
            and set(record["capabilities"]) == frontier.workers.get(node),
            "static profile must match the preconfigured worker",
        )
    for key in ("storage_identity", "reader_identity", "instance_id"):
        require(len({v[key] for v in profiles.values()}) == len(profiles), "duplicate static identity")
    for provider, regions in config.get("provider_regions", {}).items():
        require(provider in frontier.providers and isinstance(regions, list), "unknown placement policy")
        for region in regions:
            identifier(region)
    for key, value in config.get("memory_bytes", {}).items():
        identifier(key)
        integer(value, 1)
    return config


def validate(record, kind, releases, now):
    require(set(profile(record)) == FIELDS and record["data_kind"] == kind, "unexpected enrollment fields")
    require(digest(record["release_sha256"]) in releases, "release not approved")
    keys = [digest(record[k]) for k in ("worker_token_sha256", "reader_token_sha256", "reader_cert_sha256")]
    require(len(set(keys)) == len(keys), "use distinct credentials")
    address(record["address"])
    integer(record["port"], 1, 65535)
    require(seconds(record["expires_at"]) > now, "expired enrollment")


def check_static(frontier, record):
    protected = set(frontier.workers) | {frontier.consumer}
    require(not protected.intersection((record["node_id"], record["reader_identity"])), "static role collision")
    for existing in frontier.elastic.get("profiles", {}).values():
        require(
            all(record[k] != existing[k] for k in ("storage_identity", "instance_id", "reader_identity"))
            and record["node_id"] != existing["reader_identity"],
            "static owner collision",
        )


def change(frontier, node, expected, *, record=None, state="active"):
    """Local-only compare-and-swap. Never transfer an existing outbox to a new instance."""
    identifier(node)
    integer(expected)
    require(state in ("active", "draining", "revoked"), "invalid deployment state")
    with database(frontier.path, write=True) as db:
        now = frontier.clock()
        prior = db.execute("SELECT * FROM deployments WHERE node=?", (node,)).fetchone()
        require(expected == (prior["generation"] if prior else 0), "stale deployment generation")
        require(not prior or prior["state"] != "revoked", "retired identity")
        if record is None:
            require(prior and state != "active", "provide trusted deployment to enroll or resume")
            record = decode(prior["record"])
        else:
            require(state != "revoked", "revoke the existing deployment")
            validate(record, frontier.kind, frontier.elastic.get("releases", ()), now)
            check_static(frontier, record)
            require(record["node_id"] == node, "wrong registration target")
            if prior:
                old = decode(prior["record"])
                require(all(record[k] == old[k] for k in BINDING), "node owner cannot change")
            else:
                require(
                    not db.execute("SELECT 1 FROM attempts WHERE node_id=? LIMIT 1", (node,)).fetchone()
                    and not db.execute("SELECT 1 FROM operations WHERE actor=? LIMIT 1", (node,)).fetchone(),
                    "historical worker identity",
                )
        reader = record["reader_identity"]
        require(
            not db.execute("SELECT 1 FROM deployments WHERE node=? OR reader=?", (reader, node)).fetchone(),
            "worker and reader identities must be disjoint",
        )
        if state == "revoked":
            require(prior["state"] == "draining", "drain before revoking")
            require(
                not db.execute("SELECT 1 FROM held_inputs WHERE owner=? AND until>?", (node, now)).fetchone(),
                "unreconciled node custody",
            )
            for statement in (
                "SELECT 1 FROM attempts WHERE node_id=? AND reported IS NULL",
                "SELECT 1 FROM batches WHERE node_id=? AND state!='CLEANED' AND lost IS NULL",
                "SELECT 1 FROM tasks WHERE node=? AND state IN ('LEASED','READY','DEFERRED')",
            ):
                require(not db.execute(statement + " LIMIT 1", (node,)).fetchone(), "unreconciled node custody")
        if prior and prior["state"] == state and prior["record"] == wire(record):
            return expected
        generation = expected + 1
        for key in ("worker_token_sha256", "reader_token_sha256", "reader_cert_sha256"):
            owner = db.execute("SELECT node,role FROM deployed_keys WHERE digest=?", (record[key],)).fetchone()
            if owner:
                require(
                    tuple(owner) == (node, key) and prior and decode(prior["record"])[key] == record[key],
                    "credential reused or superseded",
                )
            else:
                db.execute("INSERT INTO deployed_keys VALUES(?,?,?,?)", (record[key], node, key, generation))
        db.execute(
            """INSERT INTO deployments VALUES(?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(node) DO UPDATE SET generation=excluded.generation,state=excluded.state,
            token_hash=excluded.token_hash,reader_hash=excluded.reader_hash,cert_hash=excluded.cert_hash,
            address=excluded.address,expires=excluded.expires,record=excluded.record""",
            (
                node,
                record["instance_id"],
                record["storage_identity"],
                reader,
                generation,
                state,
                record["worker_token_sha256"],
                record["reader_token_sha256"],
                record["reader_cert_sha256"],
                record["address"],
                record["expires_at"],
                wire(record),
            ),
        )
        db.execute("INSERT INTO deployment_log VALUES(?,?,?,?,?)", (node, generation, now, state, wire(record)))
        db.execute("DELETE FROM worker_room WHERE node=?", (node,))
        db.execute("DELETE FROM worker_status WHERE node=?", (node,))
        return generation


def live(frontier, row, now):
    return (
        row is not None
        and row["state"] != "revoked"
        and row["expires"] > now
        and decode(row["record"])["release_sha256"] in frontier.elastic.get("releases", ())
    )


def roster(frontier, db, now):
    result = dict(frontier.workers)
    if frontier.elastic.get("releases"):
        for row in db.execute("SELECT * FROM deployments WHERE state='active' AND expires>?", (now,)):
            if live(frontier, row, now):
                result[row["node"]] = set(decode(row["record"])["capabilities"])
    return result


def allowed_here(frontier, provider):
    """Catalog and directory probes execute at the authority; they have no Worker geography."""
    allowed = frontier.elastic.get("provider_regions", {}).get(provider)
    return allowed is None or frontier.elastic.get("authority_region") in allowed


class Principal(str):
    """A network-authenticated actor, bound to the observed generation through the write lock."""

    def __new__(cls, node, generation):
        obj = super().__new__(cls, node)
        obj.generation = generation
        return obj


def authenticate(frontier, token, peer):
    if not frontier.elastic.get("releases"):
        return None
    try:
        key = secret_hash(token)
    except ValueError:
        return None
    with database(frontier.path) as db:
        row = db.execute("SELECT * FROM deployments WHERE token_hash=? AND address=?", (key, peer)).fetchone()
        if live(frontier, row, frontier.clock()):
            return Principal(row["node"], row["generation"])


def lookup(frontier, db, node, now):
    if node in frontier.workers:
        require(not isinstance(node, Principal), "conflicting static identity")
        return frontier.elastic.get("profiles", {}).get(node), "active"
    row = db.execute("SELECT * FROM deployments WHERE node=?", (node,)).fetchone()
    require(live(frontier, row, now), "unregistered or unavailable worker")
    require(not isinstance(node, Principal) or node.generation == row["generation"], "stale worker identity")
    return decode(row["record"]), row["state"]


def endpoint(frontier, consumer, node):
    require(consumer == frontier.consumer and identifier(node) not in frontier.workers, "not a dynamic reader")
    with database(frontier.path) as db:
        record, _ = lookup(frontier, db, node, frontier.clock())
        return {k: record[k] for k in PUBLIC}
