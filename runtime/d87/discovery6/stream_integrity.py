"""Pin the compressed parent before reusing local provenance, independently of public rows."""
import hashlib
import json
import os
import tempfile
import time
from pathlib import Path

from creeperman.recall_streaming import get_header, iter_rows, save_increment
from stream_receipt import batch_receipt, canonical_receipt


def file_digest(path):
    with path.open('rb') as fp:
        return hashlib.file_digest(fp, 'sha256').hexdigest()


def seal_path(path):
    return path.with_name(path.name + '.integrity.json')


def pin_parent(path):
    """Require a preexisting independent hash. Do not bootstrap trust from the input itself."""
    version = path.name.removesuffix('.json.gz')
    audit = path.parent.parent / 'guardrail' / version / 'audit.json'
    side = seal_path(path)
    sources = [p for p in (side, audit) if p.is_file()]
    if not sources:
        raise ValueError('no independent file seal for ' + path.name + '; complete the local audit first')
    sha = file_digest(path)
    snap = get_header(path)
    for p in sources:
        record = json.loads(p.read_bytes())
        if (record.get('snapshot_file') != path.name or record.get('input_sha256') != sha
                or record.get('snapshot') != snap['snapshot'] or record.get('baseline') != snap['baseline']
                or snap['baseline'] != 'merge261121-3'):
            raise ValueError('wrong parent identity or SHA-256: ' + p.name)
        if p == side and record.get('schema') != 'stream-file-v1':
            raise ValueError('unknown stream seal')
    return dict(snapshot_file=path.name, snapshot=snap['snapshot'], input_sha256=sha,
                scope='previous_stream_file' if side in sources else 'legacy_local_audit_only')


def local_receipt(batch, rows):
    return batch_receipt(batch, ((row['batch_digest'], row['line'], y, h, row['first'], batch)
                                 for (y, h), row in rows.items()))


def check_receipt(batch, rows, proof):
    if canonical_receipt(local_receipt(batch, rows)) != canonical_receipt(proof):
        raise ValueError('cloud first receipt differs from immutable inbox')


def _compare(existing, rebuilt, metadata):
    """Verify older exports too, even when they predate integrity metadata and day_index."""
    for field in ('snapshot', 'reviewed', 'delta_digest', 'proof'):
        if canonical_receipt(get_header(existing, field)) != canonical_receipt(metadata[field]):
            raise ValueError('different existing export ' + field)
    original = iter_rows(existing)
    for row in iter_rows(rebuilt):
        if canonical_receipt(next(original, None)) != canonical_receipt(row):
            raise ValueError('different existing receipt')
    if next(original, None) is not None:
        raise ValueError('extra existing receipt')


def save_verified(src, dest, pin, metadata, packet, expected, rows, proof, *, verify=False):
    """Stage locally, check the inherited input again, then publish without overwriting files."""
    batch = metadata['delta_digest']
    check_receipt(batch, rows, proof)
    info = dict(schema='stream-provenance-v1', parent=pin, receipt=proof,
                scope='cloud_new_dated_batch_only')
    metadata = dict(metadata, stream_integrity=info)
    if dest == src:
        raise ValueError('source equals destination')
    with tempfile.TemporaryDirectory(prefix='.stream-', dir=dest.parent) as folder:
        tmp = Path(folder) / dest.name
        count = save_increment(src, tmp, metadata, packet, expected, rows)
        if file_digest(src) != pin['input_sha256']:
            raise ValueError('parent export changed during reconstruction')
        if verify:
            for _ in range(120):
                if dest.is_file() and dest.stat().st_size:
                    break
                time.sleep(2)
            prior = file_digest(dest)
            if seal_path(dest).exists():
                pin_parent(dest)
            _compare(dest, tmp, metadata)
            if file_digest(dest) != prior:
                raise ValueError('verified export changed during comparison')
            return count
        snap = metadata['snapshot']
        attestation = dict(schema='stream-file-v1', snapshot_file=dest.name, snapshot=snap['snapshot'],
                           baseline=snap['baseline'], input_sha256=file_digest(tmp), provenance=info)
        marker = seal_path(dest)
        staged = seal_path(tmp)
        staged.write_bytes(canonical_receipt(attestation) + b'\n')
        # Install the archive first. Interrupted publications stay unusable as parents until
        # a separate audit pins the archive. Hard linking is atomic and never replaces files.
        if marker.exists():
            raise FileExistsError(marker)
        os.link(tmp, dest)
        os.link(staged, marker)
        return count
