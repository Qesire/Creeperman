"""D136. Cross-check RR names against physical extents without network access."""
import io
import struct

import pytest

from creeperman import source_media
from creeperman.media_reader import UnsupportedOpticalFilesystem
from test_source_media import task

pycdlib = pytest.importorskip("pycdlib")

PVD = 16 * 2048
SVD = 17 * 2048


def member(image, iso, rr, url):
    payload=f'<a href="http://{url}.example/item">text</a>'.encode()
    image.add_fp(io.BytesIO(payload),len(payload),iso_path=iso,rr_name=rr)
def make(*,deep=False,symlink=False,dir=False):
    image=pycdlib.PyCdlib()
    image.new(interchange_level=3,rock_ridge="1.09")
    member(image,"/A.BIN;1","only.htm","only")
    member(image,"/B.HTM;1","good.htm","good")
    if dir:
        image.add_directory(iso_path='/Z',rr_name='docs')
        member(image,"/Z/CHILD.HTM;1","child.htm","child")
        path=b'Z'
    else:
        member(image,"/Z.HTM;1","last.htm","last")
        path=b'Z.HTM;1'
    if symlink:
        image.add_symlink(symlink_path='/LINK.HTM;1', rr_symlink_name='link.htm', rr_path='good.htm')
    if deep:
        base=""
        for i in range(10):
            base+=f"/D{i}"
            image.add_directory(iso_path=base,rr_name=f'd{i}')
        member(image,base+'/DEEP.HTM;1','deep.htm','deep')
    out=io.BytesIO();image.write_fp(out);image.close()
    data=bytearray(out.getvalue())
    base=int.from_bytes(data[PVD+158:PVD+162],'little')*2048
    pos=base
    while data[pos]:
        length=data[pos]
        name=data[pos+33:pos+33+data[pos+32]]
        if name==path:
            short=33+len(name)+(len(name)%2==0)
            assert data[pos+length]==0
            data[pos]=short
            data[pos+short:pos+length]=bytes(length-short)
            return bytes(data)
        pos+=length
    raise RuntimeError('no matching record')


def chain(missing):
    iso=pycdlib.PyCdlib()
    iso.new(interchange_level=3,rock_ridge="1.09")
    for iso_name,rr,payload in [('A','a.htm',b'<a href="http://good.example/">good</a>'),('B','chain.htm',b'<a href="http://prefix.example/">first</a>'.ljust(2048,b' ')),('C','clone.htm',b'<a href="http://tail.example/">tail</a>')]:
        iso.add_fp(io.BytesIO(payload),len(payload),iso_path=f'/{iso_name}.HTM;1',rr_name=rr)
    out=io.BytesIO()
    iso.write_fp(out)
    iso.close()
    data=bytearray(out.getvalue())
    base=int.from_bytes(data[PVD+158:PVD+162],'little')*2048
    pos=base
    while data[pos]:
        length=data[pos]
        name=data[pos+33:pos+33+data[pos+32]]
        if name==b'B.HTM;1':
            data[pos+25]|=128
        if name==b'C.HTM;1':
            data[pos+33]=ord('B')
        if name[0]==ord(missing):
            data[pos+40:pos+length]=bytes(length-40)
        pos+=length
    return bytes(data)


def tail_conflict(mode):
    iso=pycdlib.PyCdlib()
    iso.new(interchange_level=3,rock_ridge="1.09")
    for iso_name,rr,payload in [('A','alpha.htm',b'<a href="http://good.example/">good</a>'),('B','chain.htm',b'<a href="http://prefix.example/">first</a>'.ljust(2048,b' ')),('C','clone.htm',b'<a href="http://tail.example/">tail</a>'),('Z','mixed.htm',b'<a href="http://last.example/">last</a>')]:
        iso.add_fp(io.BytesIO(payload),len(payload),iso_path=f'/{iso_name}.HTM;1',rr_name=rr)
    out=io.BytesIO()
    iso.write_fp(out)
    iso.close()
    data=bytearray(out.getvalue())
    base=int.from_bytes(data[PVD+158:PVD+162],'little')*2048
    pos=base
    while data[pos]:
        length=data[pos]
        name=data[pos+33:pos+33+data[pos+32]]
        if name==b'B.HTM;1':
            data[pos+25]|=128
        if name==b'C.HTM;1':
            data[pos+33]=ord('B')
        if name==b'Z.HTM;1':
            data[pos+40:pos+length]=bytes(length-40)
        pos+=length
    return bytes(data).replace(b'clone.htm',mode)


def inspect(data):
    meta={}
    stream=io.BytesIO(data)
    rows=list(source_media.iso_records(None,task(data),lambda ph,c:meta.update(c),stream=stream))
    assert stream.getvalue()==data
    links={row["url"]:row for kind,row in rows if kind=="source_link"}
    return meta,rows,links

@pytest.mark.parametrize("opts",[{},dict(dir=True),dict(deep=True),dict(symlink=True)])
def test_mixed_rr_cannot_lose_rr_only_link(opts):
    data=make(**opts)
    meta,rows,links=inspect(data)
    assert not meta["iso_walk_complete"] and not meta["optical_metadata"]["complete"]
    assert any(k=="rejection" and r.get("reason")=="iso_directory_record_unreadable" for k,r in rows)
    assert links["http://only.example/item"]["locator"]=="iso:rr_path:/only.htm"
    assert links["http://good.example/item"]["locator"]=="iso:rr_path:/good.htm"
    if opts.get("deep"):
        assert links["http://deep.example/item"]["locator"]=="iso:rr_path:/d0/d1/d2/d3/d4/d5/d6/d7/d8/d9/deep.htm"
    if opts.get("symlink"):
        assert any(k=="rejection" and r.get("reason")=="iso_symlink_not_followed" for k,r in rows)
    for row in links.values():
        assert row["observed_year"] is None and row["year_evidence_for_target"] is False
        assert b"".join(data[i:i+n] for i,n in row["media_member"]["byte_ranges"]).find(row["url"].encode())>=0

def test_chain_no_rr_head_never_orphans_tail():
    meta,rows,links=inspect(chain("B"))
    assert not meta["iso_walk_complete"] and not meta["optical_metadata"]["complete"]
    assert "http://good.example/" in links
    assert all("clone.htm" not in row["locator"] for row in links.values())
    if "http://tail.example/" in links:
        assert "http://prefix.example/" in links
        assert len(links["http://tail.example/"]["media_member"]["byte_ranges"])==2

def test_chain_no_rr_tail_keeps_existing_complete_record():
    meta,rows,links=inspect(chain("C"))
    assert meta["iso_walk_complete"] and meta["optical_metadata"]["complete"]
    assert "http://good.example/" in links
    for url in ["http://prefix.example/", "http://tail.example/"]:
        assert links[url]["locator"]=="iso:rr_path:/chain.htm"
        assert len(links[url]["media_member"]["byte_ranges"])==2

@pytest.mark.parametrize("level,joliet,version",[(3,3,1),(4,None,2)])
def test_volume_version(level,joliet,version):
    iso=pycdlib.PyCdlib()
    iso.new(interchange_level=level,joliet=joliet)
    out=io.BytesIO();iso.write_fp(out);iso.close()
    data=bytearray(out.getvalue())
    assert data[PVD+6]==data[PVD+881]==1
    assert data[SVD+6]==data[SVD+881]==version
    assert inspect(bytes(data))[0]["iso_walk_complete"]
    data[SVD+881]=3
    with pytest.raises(UnsupportedOpticalFilesystem,match="File structure version expected to be 1"):
        inspect(bytes(data))
def test_mixed_rr_collisions_are_not_double_counted():
    from pycdlib.pycdlibexception import PyCdlibInvalidInput, PyCdlibInvalidISO
    data=make().replace(b"only.htm", b"good.htm")
    try:
        meta,rows,links=inspect(data)
    except (PyCdlibInvalidInput,PyCdlibInvalidISO,UnsupportedOpticalFilesystem):
        return
    assert not meta["iso_walk_complete"]
    selected=[row["locator"] for kind,row in rows if kind=="source_link"]
    assert len(selected)==len(set(selected))

@pytest.mark.parametrize("tail_name",[b"chain.htm",b"alpha.htm",b"clone.htm"])
def test_rr_second_extent_cannot_mask_a_head(tail_name):
    meta,rows,links=inspect(tail_conflict(tail_name))
    assert not meta["iso_walk_complete"]
    assert links["http://good.example/"]["locator"]=="iso:rr_path:/alpha.htm"
    for url in ["http://prefix.example/", "http://tail.example/"]:
        assert links[url]["locator"]=="iso:rr_path:/chain.htm"
        assert len(links[url]["media_member"]["byte_ranges"])==2

def test_missing_rr_before_dot_volume_declaration():
    data=bytearray(make())
    root=int.from_bytes(data[PVD+158:PVD+162],"little")*2048
    pos=root
    while data[pos+33:pos+40]!=b"Z.HTM;1":
        assert data[pos]
        pos+=data[pos]
    end=pos+data[pos]
    data[root:end]=data[pos:end]+data[root:pos]
    meta,rows,links=inspect(bytes(data))
    assert not meta["iso_walk_complete"]
    assert links["http://only.example/item"]["locator"]=="iso:rr_path:/only.htm"
