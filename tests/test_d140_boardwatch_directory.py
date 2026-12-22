"""Synthetic contact cards at the reviewed positions. No public network use."""
from copy import deepcopy
import hashlib
from pathlib import Path
import os

import pytest

from creeperman.d140 import boardwatch_directory as board, custodian_awards as ca
from creeperman.d140.common import fingerprint, wire
from test_d140_custodian_awards import drain, enqueue
from test_d140_local import start, current


def cards():
    rows = [b''] * 37980
    for i, line in {
        103:b"July/August 1997",106:b"Volume 2, Issue - July/August 1997",
        109:b"BOARDWATCH MAGAZINE DIRECTORY OF INTERNET SERVICE PROVIDERS",
        500:b'http://www.article.com',
        12400:b"COMPANY DESCRIPTION",12416:b"Total POPs: 37 CWIX global backbone",
        12438:b"MailTo: sample",12444:b"http://www.dir.com or",12446:b"http://www.other.com",
        37339:b"PONTOS DE PRESENCA",37340:b"DA RNP (POPs)",
        37343:b"State: A",37344:b"Institution: AAA - research",
        37349:b"MailTo: info @ pop-aa.rnp.br",37350:b"http://www.pop-aa.rnp.br/",
        37366:b"State: B",37367:b"Institution: BBB - research",
        37371:b"MailTo: info @ pop-bb.rnp.br",37372:b"http://www.pop-cc.rnp.br",
        37973:b"DOMAINS",37974:b"www.domain.com"
    }.items():
        rows[i-1]=line
    return rows


def test_layout_claims_exact_fields_only():
    data=cards()
    raw=b"\n".join(data)
    rows=list(board._fields(raw))
    assert [r["line"] for r in rows]==[12444,12446,37350]
    for r in rows:
        assert raw[r["byte_offset"]:].startswith(r["original_url"].encode())
    data[12400-1]=b'OTHER COLUMN'
    assert len(list(board._fields(b"\n".join(data))))==1
    data[37339-1]=b'UNRELATED'
    assert not list(board._fields(b"\n".join(data)))
    data[103-1]=b"1996"
    with pytest.raises(ValueError):
        list(board._fields(b"\n".join(data)))


def test_select_only_verified_contact_and_replay(tmp_path,monkeypatch):
    raw=b"\n".join(cards())
    proof=dict(recipe=board.VERSION,source_url=board.URL,source_sha256=board.BODY,date_url=board.METADATA,
               issue_date="1997-08",publication=board.TITLE,masthead=[103,106,109],rows=list(board._fields(raw)))
    cert=dict(edition=board.ITEM,fields=fingerprint(proof),metadata="3"*64,retrieval="2"*64,
              observation="4"*32,scope="5"*64)
    receipt=dict(url=board.URL,bytes=board.SIZE,sha256=board.BODY,http=200)
    _,cfg,box=start(tmp_path,cold=False,records=20)
    def run(x):
        return ca.propose(box,cfg,profile="boardwatch",original=x,certificate=cert,receipt=receipt,
                          reviewer="test",wanted=[("www.dir.com",1997)])
    with pytest.raises(ValueError):
        run(proof)
    monkeypatch.setattr(board,"FIELDS",cert["fields"])
    plan=run(proof)
    assert ca.preview(box,cfg,plan)["prospective_keys"]==1
    with pytest.raises(ValueError):
        enqueue(box,cfg,plan,receipt,certificate=dict(cert,metadata="7"*64))
    counterfeit=deepcopy(proof)
    counterfeit["rows"][0]["line"]+=1
    with pytest.raises(ValueError):
        run(counterfeit)
    assert enqueue(box,cfg,plan,receipt,certificate=cert)["state"]=="queued"
    assert drain(box,cfg)["net"]==1
    r=current(box.root)["www.dir.com",1997]
    assert r["initial_observation"]["year_evidence_for_target"] is False
    assert r["evidence"]["kind"]=="listed_website_entry"
    assert r["evidence_type"]=="historical_directory"
    assert r["record_locator"]["line"]==12444
    assert enqueue(box,cfg,plan,receipt,certificate=cert)["state"]=="settled"
    assert not drain(box,cfg)


@pytest.mark.skipif(not os.getenv("D140_RETAINED_BOARDWATCH"),reason="archived Boardwatch audit not mounted")
def test_bound_original():
    import json
    source=Path(os.environ["D140_RETAINED_BOARDWATCH"])
    raw=(source/"ocr.bin").read_bytes()
    meta=(source/"meta.bin").read_bytes()
    receipt=json.loads((source/"inspection.json").read_bytes())
    proof,cert=board.extract(raw,meta,receipt)
    assert fingerprint(proof)==board.FIELDS==cert["fields"]
    assert len(proof["rows"])==19
    for row in proof["rows"]:
        assert raw[row["byte_offset"]:].startswith(row["original_url"].encode())
    with pytest.raises(ValueError):
        board.extract(raw[:-1]+bytes([raw[-1]^1]),meta,receipt)
    with pytest.raises(ValueError):
        board.extract(raw,meta+b" ",receipt)
