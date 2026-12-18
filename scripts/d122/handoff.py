"""Write one notification to the bound worker journal and fsync before replying."""
import hashlib,json,os,tempfile
from pathlib import Path
assert set(item)=={'job','recovery_id','generation'}
raw=json.dumps(item,sort_keys=True,separators=(',',':')).encode()
key=hashlib.sha256(raw).hexdigest()
root=Path('source-worker')
if not (root/'binding.json').is_file():raise RuntimeError('missing worker journal')
folder=root/'d122-inbox'
folder.mkdir(mode=0o700,exist_ok=True)
if folder.is_symlink():raise RuntimeError('unexpected link')
fd,path=tempfile.mkstemp(dir=folder,suffix='.tmp')
try:
    with os.fdopen(fd,'wb') as f:
        f.write(raw);f.flush();os.fsync(f.fileno())
    os.replace(path,folder/(key+'.json'))
    for d in (folder,root):
        handle=os.open(d,os.O_DIRECTORY|os.O_RDONLY)
        try:os.fsync(handle)
        finally:os.close(handle)
finally:
    Path(path).unlink(missing_ok=True)
print(json.dumps(key))
