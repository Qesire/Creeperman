import hashlib,json,sys,os,subprocess,time
from pathlib import Path
def require(ok):
 if not ok: raise RuntimeError("OCR lane verification failed")
def sha(b):return hashlib.sha256(b).hexdigest()
root=Path.cwd()
require(root==Path('/home/azureuser/Creeperman/work/azure-edge/aws-receipts') and root.resolve()==root and os.getuid()!=0)
require((root.parent/'recall/inbox').resolve(strict=True)==root.parent/'recall/inbox')
def verify(seal):
 checks=root/'checks.json'
 require(not checks.is_symlink() and sha(checks.read_bytes())==seal)
 for name,d in json.loads(checks.read_bytes()).items():
  f=root/name
  require(f.resolve(strict=True)==f and f.is_relative_to(root) and sha(f.read_bytes())==d)
 for f in ('state.sqlite3','lock','trial.json','trial.mode'):
  require(not (root/f).is_symlink())
 sys.path.insert(0,str(root))
 import ocr_relay as app
 import taildrop_recv as wire
 require(Path(app.__file__).resolve()==root/'ocr_relay.py')
 require(Path(app.ocr.__file__).resolve()==root/'creeperman/recall_offline.py')
 require('disk_floor' in __import__('inspect').signature(app.ocr.run).parameters)
 me=json.loads(wire.get_local())['Self']
 require(sha(me['ID'].encode())==wire.AZURE)
 if 'AZURE'=='AWS':
  import requests,taildrop_send
  taildrop_send.target()
 return app

if __name__=='__main__':
 app=verify(sys.argv.pop(1))
 app.main()
