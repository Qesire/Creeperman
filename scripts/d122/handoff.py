"""Write one notification to the bound worker journal and fsync before replying."""
import hashlib,json,os,tempfile
from pathlib import Path
batch=items if 'items' in globals() else [item]
if not isinstance(batch,list) or not 1<=len(batch)<=10:raise ValueError('invalid handoff batch')
if any(set(value)!={'job','recovery_id','generation'} for value in batch):raise ValueError('invalid hint')
root=Path('source-worker')
if not (root/'binding.json').is_file():raise RuntimeError('missing worker journal')
folder=root/'d122-inbox'
folder.mkdir(mode=0o700,exist_ok=True)
if folder.is_symlink():raise RuntimeError('unexpected link')
keys=[]
for value in batch:
    raw=json.dumps(value,sort_keys=True,separators=(',',':')).encode()
    key=hashlib.sha256(raw).hexdigest()
    fd,path=tempfile.mkstemp(dir=folder,suffix='.tmp')
    try:
        with os.fdopen(fd,'wb') as f:
            f.write(raw);f.flush();os.fsync(f.fileno())
        os.replace(path,folder/(key+'.json'))
        keys.append(key)
    finally:
        Path(path).unlink(missing_ok=True)
for d in (folder,root):
    handle=os.open(d,os.O_DIRECTORY|os.O_RDONLY)
    try:os.fsync(handle)
    finally:os.close(handle)
print(json.dumps(keys if 'items' in globals() else keys[0]))
