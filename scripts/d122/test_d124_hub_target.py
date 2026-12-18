"""Migrated authority routing stays independent of worker inbox routes."""
import json
import os
import shlex
import types

import pytest

import bridge
import transport_d122


@pytest.fixture(autouse=True)
def isolated_configuration(monkeypatch):
    for name in ('HUB_NODE', 'HUB_EDGE', 'LOCAL_NODE', 'LOCAL_EDGE', 'SSH_DIR'):
        monkeypatch.delenv('CREEPERMAN_BRIDGE_' + name, raising=False)


def test_existing_azure_authority_remains_default(monkeypatch):
    calls = []
    monkeypatch.setattr(bridge, 'ssh', lambda node, code: calls.append((node, code)) or [])
    assert bridge.on_hub('list', 'live') == []
    assert calls[0][0] == 'azure'


def test_migrated_hub_and_gcp_worker_use_separate_directories(monkeypatch):
    monkeypatch.setenv('CREEPERMAN_BRIDGE_HUB_NODE', 'gcp')
    edge = '/srv/authority edge'
    monkeypatch.setenv('CREEPERMAN_BRIDGE_HUB_EDGE', edge)
    calls = []
    def execute(cmd, **kwargs):
        calls.append((cmd, kwargs))
        return types.SimpleNamespace(returncode=0, stdout=b'[]', stderr=b'')
    monkeypatch.setattr(transport_d122.subprocess, 'run', execute)
    assert bridge.on_hub('list', 'live') == []
    transport_d122.remote('gcp', 'print([])')
    assert calls[0][0][-2] == calls[1][0][-2] == 'creeperman-gcp'
    assert shlex.split(calls[0][0][-1])[1] == edge
    assert calls[1][0][-1].startswith('cd ~/Creeperman/work/gcp-edge ')
    assert 'StrictHostKeyChecking=yes' in calls[0][0]


def test_migrated_authority_requires_explicit_edge(monkeypatch):
    monkeypatch.setenv('CREEPERMAN_BRIDGE_HUB_NODE', 'gcp')
    with pytest.raises(ValueError, match='HUB_EDGE'):
        bridge.on_hub('list', 'live')


@pytest.mark.parametrize('edge', ['relative/edge', '/srv/line\nbreak', '/srv/null\x00'])
def test_invalid_remote_directory_is_rejected(edge, monkeypatch):
    monkeypatch.setenv('CREEPERMAN_BRIDGE_HUB_NODE', 'gcp')
    # NUL cannot be placed in an OS environment, so validate that case directly.
    if '\x00' in edge:
        with pytest.raises(ValueError):
            transport_d122.remote('gcp', 'print([])', edge=edge)
    else:
        monkeypatch.setenv('CREEPERMAN_BRIDGE_HUB_EDGE', edge)
        with pytest.raises(ValueError):
            transport_d122.hub_target()


def test_remote_path_shell_characters_remain_literal(monkeypatch):
    edge = '/srv/authority $(touch should-not-run); quoted\' name'
    calls = []
    def execute(cmd, **kwargs):
        calls.append(cmd)
        return types.SimpleNamespace(returncode=0, stdout=b'[]', stderr=b'')
    monkeypatch.setattr(transport_d122.subprocess, 'run', execute)
    transport_d122.remote('gcp', 'print([])', edge=edge)
    assert shlex.split(calls[0][-1])[1] == edge
    assert transport_d122._remote_directory('~/authority edge') == '"$HOME"/\'authority edge\''


@pytest.mark.skipif(os.name == 'nt', reason='Authority node paths are POSIX')
def test_local_authority_uses_its_own_environment(tmp_path, monkeypatch):
    worker, authority = tmp_path / 'worker', tmp_path / 'authority'
    for edge in (worker, authority):
        (edge / 'venv/bin').mkdir(parents=True)
        (edge / 'venv/bin/python').touch()
    monkeypatch.setenv('CREEPERMAN_BRIDGE_LOCAL_NODE', 'gcp')
    monkeypatch.setenv('CREEPERMAN_BRIDGE_LOCAL_EDGE', str(worker))
    monkeypatch.setenv('CREEPERMAN_BRIDGE_HUB_NODE', 'gcp')
    monkeypatch.setenv('CREEPERMAN_BRIDGE_HUB_EDGE', str(authority))
    monkeypatch.setattr(transport_d122.shutil, 'which', lambda _: '/usr/bin/ssh')
    calls = []
    def execute(cmd, **kwargs):
        calls.append((cmd, kwargs))
        return types.SimpleNamespace(returncode=0, stdout=json.dumps([]).encode(), stderr=b'')
    monkeypatch.setattr(transport_d122.subprocess, 'run', execute)
    bridge.on_hub('list', 'live')
    transport_d122.remote('gcp', 'print([])')
    assert calls[0][1]['cwd'] == authority
    assert calls[1][1]['cwd'] == worker
    assert calls[0][0][0] == str(authority / 'venv/bin/python')
