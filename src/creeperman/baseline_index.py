"""Content-bound sparse seek table over the six sorted, frozen authority files."""
import hashlib
import json
import mmap
import os
import struct
import tempfile
from bisect import bisect_right
from concurrent.futures import ThreadPoolExecutor
from functools import lru_cache
from pathlib import Path

from .core import YEARS, annual_hits, audit_binding, bit, canonical, host

STRIDE = 256 * 1024
ENTRY = struct.Struct('>QH')
HASH_BLOCK = 4 << 20


def cache_dir(audit, binding):
    return audit.parent.parent / 'work' / 'baseline-index' / binding['id']


def _anchors(stream):
    """Each checkpoint is a complete nonempty row at a known line boundary."""
    position = 0
    while True:
        stream.seek(position)
        if position:
            stream.readline()
        while True:
            offset = stream.tell()
            line = stream.readline()
            if not line:
                return
            name = line.decode('ascii').strip().lower()
            if name:
                break
        key = host(name, candidate=False).encode('ascii')
        yield ENTRY.pack(offset, len(key)) + key
        position = offset + STRIDE


def _publish(path, content):
    stream = tempfile.NamedTemporaryFile(dir=path.parent, delete=False)
    tmp = Path(stream.name)
    try:
        with stream:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


def build(baseline, audit, model, dest=None):
    binding, annual = audit_binding(audit, model)
    if baseline.name != binding['baseline_id']:
        raise ValueError('baseline name mismatch')
    dest = dest or cache_dir(audit, binding)
    dest.mkdir(parents=True, exist_ok=True)
    manifest = {'schema': 'exact-host-seek-v1', 'authority': binding['id'], 'years': {}}
    for year in YEARS:
        path = baseline / f'{year}.txt'
        annual_hits(path, annual[year], set())
        with path.open('rb') as stream:
            data = b''.join(_anchors(stream))
            stream.seek(0)
            fingerprint = hashlib.file_digest(stream, 'sha256').hexdigest()
            stat = os.fstat(stream.fileno())
        if fingerprint != annual[year]['sha256']:
            raise ValueError('baseline changed during compilation')
        digest = hashlib.sha256(data).hexdigest()
        _publish(dest / (digest + '.bin'), data)
        manifest['years'][str(year)] = {'file': path.name, 'bytes': stat.st_size, 'mtime_ns': stat.st_mtime_ns,
                'sha256': fingerprint, 'distinct': annual[year]['unique_valid_domains'], 'index_sha256': digest}
    _publish(dest / 'baseline-manifest.json', canonical(manifest))
    return dest


def _unpack(data):
    keys, offsets = [], []
    pos = 0
    while pos < len(data):
        offset, size = ENTRY.unpack_from(data, pos)
        pos += ENTRY.size
        key = data[pos:pos + size].decode('ascii')
        if len(key) != size or host(key, candidate=False) != key or (keys and (keys[-1] > key or offsets[-1] >= offset)):
            raise ValueError('invalid sparse index')
        keys.append(key)
        offsets.append(offset)
        pos += size
    return keys, offsets


def _check_year(baseline, dest, row, expected, wanted, year):
    path = baseline / f'{year}.txt'
    if (row['file'], row['sha256'], row['distinct']) != (path.name, expected['sha256'], expected['unique_valid_domains']):
        raise ValueError('index authority mismatch')
    digest = row['index_sha256']
    if len(digest) != 64 or any(c not in '0123456789abcdef' for c in digest):
        raise ValueError('invalid index fingerprint')
    data = (dest / (digest + '.bin')).read_bytes()
    if hashlib.sha256(data).hexdigest() != digest:
        raise ValueError('index fingerprint mismatch')
    keys, offsets = _unpack(data)
    hits = set()
    with path.open('rb') as stream:
        size = os.fstat(stream.fileno()).st_size
        if size != row['bytes']:
            raise ValueError('baseline fingerprint/size mismatch')
        if not wanted or not size:
            if hashlib.file_digest(stream,'sha256').hexdigest() != expected['sha256']:
                raise ValueError('baseline fingerprint mismatch')
            return year, hits
        # Bind each subsequent random read to the very same bytes used by the
        # full-file hash, including when another process mutates an open file.
        full = hashlib.sha256()
        checks = []
        while raw := stream.read(HASH_BLOCK):
            full.update(raw)
            checks.append(hashlib.sha256(raw).digest())
        if full.hexdigest() != expected['sha256']:
            raise ValueError('baseline fingerprint mismatch')
        with mmap.mmap(stream.fileno(), 0, access=mmap.ACCESS_READ) as mapped:
            @lru_cache(maxsize=2)
            def block_at(number):
                data = mapped[number*HASH_BLOCK:(number+1)*HASH_BLOCK]
                if hashlib.sha256(data).digest() != checks[number]:
                    raise ValueError('baseline changed during indexed lookup')
                return data
            def read_range(start,end):
                return b''.join(block_at(i)[max(0,start-i*HASH_BLOCK):min(HASH_BLOCK,end-i*HASH_BLOCK)]
                                for i in range(start//HASH_BLOCK,(end+HASH_BLOCK-1)//HASH_BLOCK))
            ranges = {}
            for h in wanted:
                slot = bisect_right(keys, h)
                ranges.setdefault(slot, set()).add(h)
            for slot, targets in sorted(ranges.items()):
                # Only use boundaries proven against authenticated source rows.
                # Removing a checkpoint merely widens this exact-search range.
                for i in (slot - 1, slot):
                    if 0 <= i < len(keys):
                        off = offsets[i]
                        if off >= size or (off and read_range(off-1,off) != b'\n'):
                            raise ValueError('invalid index boundary')
                        newline = mapped.find(b'\n',off)
                        end = size if newline < 0 else newline+1
                        line = read_range(off,end)
                        if (b'\n' in line[:-1] or (end < size and not line.endswith(b'\n')) or
                                line.decode('ascii').strip().lower() != keys[i]):
                            raise ValueError('index/source key mismatch')
                start = offsets[slot-1] if slot else 0
                end = offsets[slot] if slot < len(keys) else size
                block = read_range(start,end).decode('ascii').lower()
                hits.update(targets.intersection(block.split()))
    return year, hits


def matching_masks(baseline, annual, binding, dest, wanted, *, years=YEARS):
    manifest = json.loads((dest / 'baseline-manifest.json').read_bytes())
    if manifest['schema'] != 'exact-host-seek-v1' or manifest['authority'] != binding['id']:
        raise ValueError('wrong compiled baseline authority')
    masks = {}
    with ThreadPoolExecutor(max_workers=len(YEARS)) as pool:
        jobs = [pool.submit(_check_year, baseline, dest, manifest['years'][str(y)], annual[y], wanted[y], y) for y in years]
        for job in jobs:
            y, hits = job.result()
            for h in hits:
                masks[h] = masks.get(h, 0) | bit(y)
    return masks
