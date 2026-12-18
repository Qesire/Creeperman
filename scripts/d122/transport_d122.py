"""Use SSH aliases backed by operator-managed keys and pinned host keys."""
import os
from pathlib import Path
import shlex
import shutil
import subprocess

NODES = ("azure", "aws", "gcp", "sy2")


def _remote_directory(edge):
    if not isinstance(edge, str) or not edge or any(c in edge for c in '\x00\n\r'):
        raise ValueError('invalid authority edge directory')
    if edge.startswith('~/'):
        return '"$HOME"/' + shlex.quote(edge[2:])
    if edge.startswith('/'):
        return shlex.quote(edge)
    raise ValueError('authority edge directory must be absolute or start with ~/')


def hub_target():
    node = os.environ.get('CREEPERMAN_BRIDGE_HUB_NODE', 'azure')
    edge = os.environ.get('CREEPERMAN_BRIDGE_HUB_EDGE')
    if node not in NODES:
        raise ValueError('unknown authority node')
    if node != 'azure' and not edge:
        # A worker's ordinary edge is not the migrated authority directory.
        raise ValueError('migrated authority requires CREEPERMAN_BRIDGE_HUB_EDGE')
    if edge:
        _remote_directory(edge)
    return node, edge


def validate():
    if not shutil.which("ssh"):
        raise RuntimeError("OpenSSH is required")
    hub_node, hub_edge = hub_target()
    local=os.environ.get('CREEPERMAN_BRIDGE_LOCAL_NODE')
    if local:
        if local not in NODES:raise ValueError('unknown local edge')
        edge=os.environ.get('CREEPERMAN_BRIDGE_LOCAL_EDGE')
        if not edge or not (Path(edge).expanduser()/'venv/bin/python').is_file():
            raise RuntimeError('local edge virtual environment is required')
        if hub_node == local and hub_edge and not (Path(hub_edge).expanduser()/'venv/bin/python').is_file():
            raise RuntimeError('local authority virtual environment is required')


def remote(node, code, timeout=80, *, edge=None):
    if node not in NODES:
        raise ValueError("unknown edge")
    directory = _remote_directory(edge) if edge is not None else f'~/Creeperman/work/{node}-edge'
    if node==os.environ.get('CREEPERMAN_BRIDGE_LOCAL_NODE'):
        validate()
        local_edge=Path(edge if edge is not None else os.environ['CREEPERMAN_BRIDGE_LOCAL_EDGE']).expanduser().resolve()
        cmd=[str(local_edge/'venv/bin/python'),'-IB','-']
        options={'cwd':local_edge}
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
           f"cd {directory} && umask 077 && venv/bin/python -IB -"]
        options={}
    result = subprocess.run(cmd, input=code.encode(), capture_output=True, timeout=timeout,**options)
    if result.returncode:
        raise RuntimeError(node, result.returncode, result.stderr.decode(errors="replace")[-600:])
    return result.stdout
