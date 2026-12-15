"""Read a sealed projection of the D33 reserve. This module never opens a network connection."""
from pathlib import Path
import gzip,hashlib,json
PIN='1cee4c07ff6adbab825e9fda9832daee5343c35890ec3d002754e208bd40fb5c'
def load63(existing,remote,done,*,path=None):
    if path is None:
        path=Path(__file__).resolve().parents[1]/'discovery63/yield/reserve63.json.gz' if Path(__file__).parent.name=='discovery6' else Path(__file__).resolve().with_name('reserve63.json.gz')
    if path.is_symlink() or path.resolve(strict=True)!=path or path.stat().st_size!=59561:
        raise ValueError('D33 projection path')
    raw=path.read_bytes()
    if hashlib.sha256(raw).hexdigest()!=PIN:
        raise ValueError('D33 projection digest')
    skip={k.casefold()for group in (existing,remote,done)for k in group}
    out={};seen=set()
    for ident,series,meta in json.loads(gzip.decompress(raw)):
        key=ident.casefold()
        if key in seen:raise ValueError('D33 duplicate')
        seen.add(key)
        if key not in skip:out[ident]=(ident,series,meta)
    if len(seen)!=2007:raise ValueError('D33 projection count')
    return out
