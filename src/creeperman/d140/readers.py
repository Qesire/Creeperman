"""Resolve only consumer-provisioned readers, independently of batches and worker input."""

from __future__ import annotations

import hashlib
import ssl
import time
from pathlib import Path

from . import registry
from .common import decode, digest, identifier, integer, require, seconds
from .transport import Client


def name(directory, node):
    # Opaque filenames also on Windows; neither paths nor hostnames come from a manifest.
    return Path(directory) / (hashlib.sha256(identifier(node).encode("ascii")).hexdigest() + ".json")


def certificate(pem):
    require(
        isinstance(pem, str) and pem.count("-----BEGIN CERTIFICATE-----") == 1,
        "expected the exact file service certificate",
    )
    return hashlib.sha256(ssl.PEM_cert_to_DER_cert(pem)).hexdigest()


def origin(address, port):
    host = registry.address(address)
    return "https://" + ("[" + host + "]" if ":" in host else host) + ":" + str(integer(port, 1, 65535))


def resolve(record, secret, node, kind, now, limits):
    require(
        set(record) == set(registry.PUBLIC)
        and record["node_id"] == node
        and record["data_kind"] == kind
        and seconds(record["expires_at"]) > now,
        "invalid or expired reader endpoint",
    )
    for key in ("node_id", "reader_identity", "storage_identity", "instance_id"):
        identifier(record[key])
    require(
        set(secret) == {"binding", "token", "certificate"}
        and {k: v for k, v in record.items() if k != "expires_at"} == secret["binding"],
        "unapproved file service identity or endpoint",
    )
    pin = digest(record["reader_cert_sha256"])
    require(certificate(secret["certificate"]) == pin, "unexpected file service certificate")
    return Client(
        origin(record["address"], record["port"]),
        secret["token"],
        limits=limits,
        ca_pem=secret["certificate"],
        certificate_sha256=pin,
    )


class Readers:
    """One consumer pull. Re-resolve on subsequent pulls, including retry-only batches."""

    def __init__(self, static, directory, control, inbox, *, clock=time.time):
        self.static, self.directory, self.control = static, Path(directory), control
        self.inbox, self.clock, self.cache = inbox, clock, {}

    def __contains__(self, node):
        return node in self.static or name(self.directory, node).is_file()

    def __getitem__(self, node):
        if node in self.static:
            return self.static[node]
        if node in self.cache and self.cache[node][0] > self.clock():
            return self.cache[node][1]
        path = name(self.directory, node)
        require(not path.is_symlink() and path.is_file(), "missing trusted reader")
        secret = decode(path.read_bytes())
        info = self.control.reader_endpoint(self.inbox.consumer, node)
        try:
            client = resolve(info, secret, node, self.inbox.kind, self.clock(), self.inbox.limits)
        except (TypeError, UnicodeError, OverflowError) as exc:
            raise ValueError("invalid reader metadata") from exc
        self.cache[node] = info["expires_at"], client
        return client
