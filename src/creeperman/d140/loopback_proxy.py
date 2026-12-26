"""Optional HTTP CONNECT transport for recorded Worker source requests only.

The caller supplies a local port, never a destination or a proxy URL. No
environment, system proxy settings, authentication or fallback routes are used.
"""
from __future__ import annotations

import http.client
import ipaddress
from dataclasses import dataclass
from urllib.parse import urlsplit

from ..source_network import public_url
from .acquire import _https_source
from .common import integer, require


@dataclass(frozen=True)
class _Loopback:
    port: int
    resolve_ia: bool = False
    _d140_source_network = True

    def __call__(self, url, agent, timeout, *, check_deadline, headers=None, _session=None):
        parsed = urlsplit(url)
        require(parsed.scheme == "https" and parsed.port is None and public_url(url) == url,
                "expected a canonical HTTPS source")
        require(all(key.lower() in ("range", "if-match", "if-none-match", "if-modified-since")
                    for key in (headers or {})), "unexpected source header")
        # The granted IA hostname may resolve differently at the Mieru
        # egress. Ask for that hostname only after all grant and public
        # address checks. HTTPS still uses the original SNI and trust store.
        name = parsed.hostname
        if self.resolve_ia and (name == "archive.org" or name.endswith(".archive.org")):
            def connect(ip, timeout, deadline):
                return self._tunnel(name, name + ":443", timeout, deadline)
        else:
            connect = self._connect
        return _https_source(url, agent, timeout, check_deadline=check_deadline,
                             headers=headers, tunnel=connect, route=self, session=_session)

    def _connect(self, ip, timeout, check_deadline):
        # CONNECT to the very same public address checked by Acquisition.
        # The outer HTTPSConnection retains the original TLS name and Host.
        addr = ipaddress.ip_address(ip)
        require(addr.is_global and not addr.is_multicast, "non-public tunnel address")
        authority = f"[{addr}]:443" if addr.version == 6 else f"{addr}:443"
        return self._tunnel(str(addr), authority, timeout, check_deadline)

    def _tunnel(self, name, authority, timeout, check_deadline):
        proxy = http.client.HTTPConnection("127.0.0.1", self.port, timeout=timeout)
        try:
            proxy.set_tunnel(name, 443, headers={"Host": authority})
            proxy.connect()
            check_deadline()
            sock, proxy.sock = proxy.sock, None
            return sock
        finally:
            proxy.close()


def opener(port: int, *, resolve_ia=False):
    """Pass as Worker(opener=opener(port)). Leave the Frontier client alone."""
    require(type(resolve_ia) is bool, "expected an IA DNS flag")
    return _Loopback(integer(port, 1, 65535), resolve_ia)
