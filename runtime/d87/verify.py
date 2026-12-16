"""Verify release bytes from a full Git clone, without executing any worker."""
import hashlib
import json
from pathlib import Path, PureWindowsPath
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[2]
PREFIX = 'runtime/d87/'


def verify(ref):
    def git(*args):
        return subprocess.check_output(['git', '-C', str(ROOT), *args])
    revision = git('rev-parse', '--verify', ref + '^{tree}').decode().strip()
    def read(path):
        return git('show', revision + ':' + PREFIX + path)
    manifest = json.loads(read('cloud.json'))
    entries = []
    for node, files in manifest.items():
        for name, row in files.items():
            entries.append((node + '/' + name, row['source'], row.get('template_sha256', row['sha256'])))
    for name, digest in json.loads(read('discovery32/version.json'))['files'].items():
        entries.append(('filter/' + name, PREFIX + 'discovery32/filter/' + name, digest))
    win = json.loads(read('discovery101/win/version101.json'))
    for name, digest in win['new'].items():
        entries.append(('win/' + name, PREFIX + 'discovery6/' + name, digest))
    entries.append(('win/policy61.py', PREFIX + 'discovery61/win/policy61.py', win['policy61']))
    for name, digest in win['fixed'].items():
        path = PureWindowsPath(name)
        if path.suffix == '.gz':
            continue  # Private catalogues are never part of the code release.
        if 'work' in path.parts:
            source = PREFIX + '/'.join(path.parts[path.parts.index('work') + 1:])
        else:
            source = 'src/creeperman/' + path.name
        entries.append(('win/' + path.name, source, digest))
    queries = [src[4:] if src.startswith('git:') else revision + ':' + src for _, src, _ in entries]
    raw = subprocess.check_output(['git', '-C', str(ROOT), 'cat-file', '--batch'],
                                  input=('\n'.join(queries) + '\n').encode())
    offset = 0
    for label, src, digest in entries:
        end = raw.index(b'\n', offset)
        header = raw[offset:end].split()
        if len(header) != 3 or header[1] != b'blob':
            raise ValueError('Missing Git blob for ' + label)
        offset = end + 1
        data = raw[offset:offset + int(header[2])]
        offset += len(data) + 1
        if label.startswith('win/') and src.startswith('src/'):
            lf = data.replace(b'\r\n', b'\n')
            if label in ('win/recall_buffer.py', 'win/recall_request_spacing.py'):
                options = [lf.removesuffix(b'\n') + b'\r\n']
            elif label in ('win/recall_crosscheck.py', 'win/recall_flow.py', 'win/recall_memory.py'):
                options = [lf.replace(b'\n', b'\r\n')]
            else:
                options = [lf]
        else:
            options = [data]
        if not any(hashlib.sha256(v).hexdigest() == digest for v in options):
            raise ValueError('SHA-256 mismatch for ' + label)
    print(f'{len(entries)} checks passed, including one parameterized SSH template')


if __name__ == '__main__':
    verify(sys.argv[1] if len(sys.argv) > 1 else 'HEAD')
