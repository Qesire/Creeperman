"""Canonical proof of one dated inbox batch. Also embedded in the read-only cloud script."""
import hashlib
import json
import re
import zlib


def canonical_receipt(value):
    return json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(',', ':'),
                      allow_nan=False).encode('ascii')


def batch_receipt(batch, records):
    """records yields (actual digest, sequence, year, host, decoded payload, first digest)."""
    if not isinstance(batch, str) or re.fullmatch('[0-9a-f]{64}', batch) is None:
        raise ValueError('bad batch digest')
    sha = hashlib.sha256(b'creeperman/dated-first-v1\n')
    n = 0
    for digest, seq, year, host, payload, first in records:
        n += 1
        if digest != batch or first != batch or type(seq) is not int or seq != n:
            raise ValueError('wrong first batch or sequence at row %d' % n)
        if (type(year) is not int or not 1996 <= year <= 2001
                or not isinstance(host, str) or not host or not isinstance(payload, dict)
                or type(payload.get('year')) is not int or payload['year'] != year
                or payload.get('hostname') != host):
            raise ValueError('invalid dated payload identity at row %d' % n)
        sha.update(canonical_receipt([digest, seq, year, host, payload]))
        sha.update(b'\n')
    if not n:
        raise ValueError('empty dated batch')
    return dict(schema='dated-first-v1', digest=batch, rows=n, sha256=sha.hexdigest())


def cloud_receipt(db, batch, page=256):
    """Check the committed payload against the pace index without holding a long read lock."""
    if type(page) is not int or not 1 <= page <= 4096:
        raise ValueError('invalid receipt page')
    row = db.execute('SELECT n FROM batches WHERE digest=?', (batch,)).fetchone()
    if row is None:
        raise ValueError('missing committed batch')
    def records():
        after = 0
        while True:
            chunk = db.execute(
                'SELECT s.digest,s.seq,s.y,s.h,s.payload,f.digest FROM sightings s '
                'LEFT JOIN pace_first f ON f.y=s.y AND f.h=s.h '
                'WHERE s.digest=? AND s.seq>? ORDER BY s.seq LIMIT ?',
                (batch, after, page)).fetchall()
            if not chunk:
                break
            for digest, seq, year, host, blob, first in chunk:
                yield digest, seq, year, host, json.loads(zlib.decompress(blob)), first
                after = seq
    proof = batch_receipt(batch, records())
    if row[0] != proof['rows']:
        raise ValueError('committed count disagrees with receipt')
    return proof
