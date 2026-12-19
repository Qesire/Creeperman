"""Forced-command entry. Its SHA-256 is part of this single authorized_keys entry."""
import os
import re
import sys
import signal
from pathlib import Path
from hashlib import sha256

# Render and pin both literals at installation, before signing this entry.
from ipaddress import IPv4Address
from pwd import getpwuid
client = '__AWS_TAILNET_IP__'
server = '__AZURE_TAILNET_IP__'
try:
    if client == server or any(str(IPv4Address(ip)) != ip for ip in (client, server)):
        sys.exit(126)
except ValueError:
    sys.exit(126)
home = Path(getpwuid(os.getuid()).pw_dir)
base=home/'Creeperman/work/azure-edge'
worker=base/'fleet56/release139/periodical_fleet.py'
addr=os.environ.get('SSH_CONNECTION','').split()
if (os.environ.get('SSH_ORIGINAL_COMMAND')!='fleet61' or os.environ.get('SSH_TTY')
    or len(addr)!=4 or addr[0]!=client or addr[2:]!=[server,'22']):
    sys.exit(126)
os.umask(0o077)
os.environ.clear()
os.environ.update(HOME=str(home),PATH='/usr/bin:/bin',LANG='C.UTF-8')
os.chdir(base)
signal.alarm(180)
if worker.resolve(strict=True)!=worker or worker.stat().st_mode&0o022:
    sys.exit(125)
raw=worker.read_bytes()
if sha256(raw).hexdigest()!='111a07cd876ac2633dbbfcdee040538378bb546e1d86922a80c73c591c1c4607':
    sys.exit(125)
sys.argv=[str(worker),'serve']
scope=dict(__name__='service61',__file__=str(worker))
exec(compile(raw,str(worker),'exec'),scope)
scope['NODE']=re.compile('aws61-a')
scope['main']()
sys.stdout.flush()
sys.stderr.flush()
os._exit(0)
