import io
import json
import time
from contextlib import contextmanager

import pytest

from creeperman.d140.acquire import Acquisition, Stop


@pytest.mark.parametrize("problem", ["", "range", "host", "item", "path", "private", "full", "etag", "quota", "disabled",
                                     "alternate", "alt_range", "alt_wrong_dir", "alt_item", "alt_unlisted",
                                     "alt_unavailable", "alt_forged", "alt_private", "alt_query"])
def test_bound_download_replica(problem):
    origin = "https://archive.org/download/issue-1/one.txt"
    host = 'dn120.ca.archive.org'
    dest = 'https://' + host + '/2/items/issue-1/' + ('two.txt' if problem == 'path' else 'one.txt')
    data = {'metadata': {'identifier': 'other' if problem == 'item' else 'issue-1'},
            'server': 'unrelated.archive.org' if problem == 'host' else host,
            'files': [{'name': 'one.txt', 'private': problem == 'private'}]}
    if problem.startswith("alt"):
        data.pop("server")
        if problem == "alt_forged":
            dest = dest.replace(host, host + ".invalid")
            host += ".invalid"
        if problem == "alt_query":
            dest += "?query=1"
        if problem == "alt_private":
            data["files"][0]["private"] = True
        loc = {"server": host, "dir": "/2/items/issue-1"}
        if problem == "alt_wrong_dir":
            loc["dir"] = "/0/items/issue-1"
        if problem == "alt_item":
            loc["dir"] = "/2/items/issue-11"
        data["alternate_locations"] = {"servers": [] if problem == "alt_unlisted" else [loc],
                                       "workable": [] if problem == "alt_unavailable" else [loc]}
    calls = []
    @contextmanager
    def opener(url, agent, timeout, *, headers=None):
        calls.append(url)
        if url.endswith('/robots.txt'):
            code, fields, body = 404, {}, b''
        elif url == origin:
            code, fields, body = 302, {'Location': dest}, b''
        elif url == "https://archive.org/metadata/issue-1":
            code, fields, body = 200, {}, json.dumps(data).encode()
        else:
            assert url == dest
            if headers and 'Range' in headers:
                assert headers == {'Range': 'bytes=0-1', 'If-Match': '"rev"'}
                code, fields = 200 if problem == 'full' else 206, {
                    'Content-Range': 'bytes 0-1/11', 'ETag': '"other"' if problem == 'etag' else '"rev"'}
            else:
                code, fields = 200, {}
            body = b'ok'
        resp = io.BytesIO(body)
        resp.status, resp.getheaders = code, fields.items
        yield resp
    cost = dict(requests=0, bytes=0, unknown=False)
    grant = dict(ia_item_servers=problem != 'disabled', source_url=origin, hosts=['archive.org'],
                 interval_s=0, bytes_max=3000000, requests_max=3 if problem == 'quota' else 6,
                 expires_at=time.time()+60)
    tx = Acquisition({'grant': grant}, cost, lambda c: None, opener=opener, agent='test', timeout=15)
    out = io.BytesIO()
    def run():
        if problem in ('range', 'full', 'etag', 'alt_range'):
            tx.authorize(origin)
            tx.get(origin, out, 2, byte_range=(0, 2, 11), validators={'If-Match': '"rev"'})
        else:
            tx.read(origin, out, 2, exact=True)
    if problem in ('', 'range', 'alternate', 'alt_range'):
        run()
        assert out.getvalue() == b'ok' and len(calls) == 5
    else:
        with pytest.raises(Stop):
            run()
        assert not out.getvalue()
        if problem not in ('full', 'etag'):
            assert dest not in calls
    assert len(calls) == cost['requests'] <= grant['requests_max']
