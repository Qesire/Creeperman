"""Use SSH aliases backed by operator-managed keys and pinned host keys."""
import os
from pathlib import Path
import shutil
import subprocess

NODES = ("azure", "aws", "gcp", "sy2")


def validate():
    if not shutil.which("ssh"):
        raise RuntimeError("OpenSSH is required")
    local=os.environ.get('CREEPERMAN_BRIDGE_LOCAL_NODE')
    if local:
        if local not in NODES:raise ValueError('unknown local edge')
        edge=os.environ.get('CREEPERMAN_BRIDGE_LOCAL_EDGE')
        if not edge or not (Path(edge).expanduser()/'venv/bin/python').is_file():
            raise RuntimeError('local edge virtual environment is required')


def remote(node, code, timeout=80):
    if node not in NODES:
        raise ValueError("unknown edge")
    if node==os.environ.get('CREEPERMAN_BRIDGE_LOCAL_NODE'):
        validate()
        edge=Path(os.environ['CREEPERMAN_BRIDGE_LOCAL_EDGE']).expanduser().resolve()
        cmd=[str(edge/'venv/bin/python'),'-IB','-']
        options={'cwd':edge}
    else:
        cmd = ["ssh", "-T", "-o", "BatchMode=yes", "-o", "ConnectTimeout=12",
           "-o", "StrictHostKeyChecking=yes"]
        control=os.environ.get('CREEPERMAN_BRIDGE_SSH_DIR')
        if control and os.name!='nt':
            folder=Path(control).expanduser()
            folder.mkdir(mode=0o700,parents=True,exist_ok=True)
            if folder.is_symlink() or folder.stat().st_uid!=os.getuid() or folder.stat().st_mode&0o077:
                raise RuntimeError('SSH control directory must be private')
            cmd+=['-o','ControlMaster=auto','-o','ControlPersist=60',
                  '-o','ControlPath='+str(folder/'%C')]
        cmd += ["creeperman-" + node,
           f"cd ~/Creeperman/work/{node}-edge && umask 077 && venv/bin/python -IB -"]
        options={}
    result = subprocess.run(cmd, input=code.encode(), capture_output=True, timeout=timeout,**options)
    if result.returncode:
        raise RuntimeError(node, result.returncode, result.stderr.decode(errors="replace")[-600:])
    return result.stdout
