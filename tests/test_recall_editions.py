import json
from hashlib import sha256
import pytest

from creeperman.recall_editions import issue_year, date_warnings
from creeperman.recall_lifecycle import SourceLedger
from test_recall_lifecycle_holdout import issue, ITEM


@pytest.mark.parametrize("value,expected", [
    ('19960422', 1996), ('199905', 1999), ('20000229', 2000), ('20010229', None),
    ('199900', None), ('199613', None), ('[20--]', None), ('[200-?]', None),
    ('199904310', None), ('2000120', None), ('20020304', None), ('2001-11-19', 2001),
])
def test_strict_compact_dates(value,expected):
    assert issue_year(value)==expected


@pytest.mark.parametrize("value,expected", [
    ('1996', 1996), ('[1998]', 1998), ('March 2001', 2001), ('May - 2000', 2000),
    ('11/1996', 1996), ('07-1999', 1999), ('1997:10', 1997), ('2001-XX-XX', 2001),
    ('1999-12', 1999), ('2000/2/29', 2000), ('29/2/2000', 2000), ('12/31/2001', 2001),
    ('2000-02-29T00:00:00Z', 2000), ('1996-06-01 00:00:00', 1996),
    ('February 29, 2000', 2000), ("['1997', '1997']", 1997),
    ('2000-13-40', None), ('2000-2005', None), ('1999-12 / 2001-01', None),
    ('1999-12-25-2000-01-01', None), ('1996, 2008', None), ('20000229, 2001', None),
    ("['1997', '1998']", None), ("['1997', '1997-13']", None),
    ('2001-02-29', None), ('2000-04-31', None), ('1997-00', None), ('1999-02-00', None),
    ('13/2001', None), ('2001:13', None), ('02/29/1999', None), ('31/04/2000', None),
    ('February 29, 2001', None), ('2001-02-29T00:00:00Z', None),
    ('2000-12-31T25:00:00Z', None), ('2000-020', None),
])
def test_separated_publication_dates(value,expected):
    assert issue_year(value)==expected


def test_edition_identifiers_warn_without_assigning_dates():
    assert date_warnings('directoryofalber2010albe',2000)==['publication_identifier_differs_from_metadata_date']
    assert date_warnings('1999-2003',1999)==['publication_identifier_spans_later_years']
    assert date_warnings('a19991009',1999,'book 1999','2009')==['publication_volume_differs_from_metadata_date']
    assert not date_warnings('sample001',1999,'Issue 1999')
    assert issue_year('directoryofalber2000albe') is None


def test_conflicting_publication_is_flagged_for_review():
    from creeperman.recall_evidence import assess
    flags = date_warnings('directoryofalber2009albe', 2000)
    status, reasons = assess('library.example.org', 2000, {'flags': flags}, {'org'})
    assert status == 'semantic_review' and 'publication_year_conflict' in reasons


@pytest.mark.parametrize('stamp,ok',[('19980203',True),('199804',True),('19981301',False),('200004',False),
                                    ('1998-13-40',False),('1998-2005',False),('1998-12 / 2001-01',False),
                                    ('02/1998',True),('1998-02-28',True)])
def test_recover_only_matching_compact_dates(tmp_path,stamp,ok):
    body,catalog,meta,rows=issue(tmp_path)
    doc=json.loads(catalog.read_bytes())
    doc['metadata']['date']=stamp
    catalog.write_text(json.dumps(doc),encoding='utf8')
    for row in [meta,*rows]:
        row.update(field_date=stamp,date_sha256=sha256(catalog.read_bytes()).hexdigest())
    with SourceLedger(tmp_path) as ledger:
        if ok:
            ledger.commit(ITEM,meta,rows)
            assert ledger.has(ITEM) and not body.exists() and not catalog.exists()
        else:
            with pytest.raises(ValueError,match='issue date mismatch'):
                ledger.commit(ITEM,meta,rows)
            assert not ledger.has(ITEM) and body.exists() and catalog.exists()


@pytest.mark.parametrize('raw,precision',[('1998-00-00','year'),('1998-12-00','month')])
def test_partial_metadata_needs_explicit_precision_and_source(tmp_path,raw,precision):
    from creeperman.recall_editions import metadata_date_hint, publication_year
    body,catalog,meta,rows=issue(tmp_path)
    doc=json.loads(catalog.read_bytes())
    doc['metadata']['date']=raw
    catalog.write_text(json.dumps(doc),encoding='utf8')
    assert issue_year(raw) is None and publication_year(raw)==1998
    for row in [meta,*rows]:
        row.update(field_date=raw,date_sha256=sha256(catalog.read_bytes()).hexdigest())
    with SourceLedger(tmp_path) as ledger:
        with pytest.raises(ValueError,match='partial issue'):
            ledger.commit(ITEM,meta,rows)
        meta.update(metadata_date_hint(raw))
        assert meta['date_precision']==precision and meta['year_evidence_for_target'] is False
        with pytest.raises(ValueError,match='partial row'):
            ledger.commit(ITEM,meta,rows)
        for row in rows:row.update(metadata_date_hint(raw))
        ledger.commit(ITEM,meta,rows)
        assert ledger.has(ITEM) and not body.exists() and not catalog.exists()


@pytest.mark.parametrize('raw',['2000-13-00','1998-00-03','1998-02-30','2000-2004','[200-?]','2002-00-00'])
def test_invalid_date_is_not_zero_padding(raw):
    from creeperman.recall_editions import publication_year, metadata_date_hint
    assert publication_year(raw) is None and not metadata_date_hint(raw)
