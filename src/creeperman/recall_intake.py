"""Bind a staged receipt to a snapshot, a named source slice and the entire row."""
import hashlib
import json
import os
from pathlib import Path
import re
import tempfile

from .recall_editions import date_warnings


def pin_once(path,content):
    path=Path(path)
    with tempfile.NamedTemporaryFile(dir=path.parent,delete=False) as f:
        temp=Path(f.name)
        f.write(content)
        f.flush()
        os.fsync(f.fileno())
    try:
        try:
            os.link(temp,path)
        except FileExistsError:
            if path.read_bytes()!=content:
                raise ValueError('different content already pinned')
    finally:
        temp.unlink(missing_ok=True)


def bind_source(state,label,version,previous,raw):
    if (state.get('label')!=label or state.get('version')!=version
            or previous.get('version')!=version or previous.get('cursor')!=state.get('start')
            or state.get('previous')!=previous.get('snapshot') or not state.get('previous')
            or not re.fullmatch('[a-f0-9]{64}',state.get('anchor',''))
            or state['cursor']<state['start']):
        raise ValueError('source slice does not match confirmed ledger')
    digest=hashlib.sha256(raw).hexdigest()
    if (state.get('sha256')!=digest or len(raw.splitlines())!=state.get('keys')
            or state.get('file')!='observations-'+digest[:16]+'.jsonl'):
        raise ValueError('different source slice')


def annotated(source):
    row=dict(source)
    title=str(row['publication'])
    row['publication']=title
    reasons=date_warnings(row['edition'],row['year'],title,row.get('volume',''))
    row['flags']=list(dict.fromkeys(['ocr_unverified',*row.get('flags',[]),*reasons]))
    if reasons:
        row['year_basis']='Metadata.date only. Possible issue-year conflict. Do not assign the identifier or volume year.'
        row['year_evidence_for_target']=False
    return row


def materialized(source,ref,number):
    if type(number) is not int or number<1:
        raise ValueError('positive one-based input line required')
    return dict(source,hostname=source['hostname'].strip().lower().rstrip('.'),source_row=f'{ref}#{number}')


def check_row(row,source,ref,number):
    expected=materialized(source,ref,number)
    def pack(r):
        return json.dumps(r,sort_keys=True,allow_nan=False,separators=(',',':'))
    if pack(row)!=pack(expected):
        raise ValueError('staged record differs from the source receipt')

