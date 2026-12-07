"""Small synthetic companion cases; recorded replay assets stay private.

The page and expected values below are explicit annotations, not golden files
copied from the candidate parser. Real-response receipts are in audit/engineering.
"""
import json
from pathlib import Path

import pytest

from creeperman.core import canonical
from creeperman.parser_factory.runtime import oracle_result, run_rule
from creeperman.source_frontier import resource

RULE = json.loads((Path(__file__).resolve().parents[1] /
    'examples/parser_factory/discmaster.textfiles.com/edition-origin.json').read_bytes())
PAGE = 'https://discmaster.textfiles.com/browse/123'
ORIGIN = 'https://archive.org/details/multiple-editions'


def page(marker, extra=''):
    return (f'<html><body id="browse"><a href="/">Home</a><a href="/browse">Browse</a>'
        f'<a href="{ORIGIN}">Origin</a><font>Edition title</font><tt>Other metadata</tt>'
        f'<tt>{marker}</tt>{extra}<table><tr><td>file.iso</td><td>2026-12-07</td></tr></table>'
        '</body></html>').encode()


@pytest.mark.parametrize('marker,year', [('1998 Compilation from', '1998'), ('1997 Magazine - Coverdisc', '1997')])
def test_companion_snapshot_and_complete_independent_expectation(marker, year):
    row = resource('collection_record', ORIGIN, url=ORIGIN, title='Edition title', description=marker,
        metadata_locator='xpath:/html/body', metadata_source_url=PAGE,
        parser_locator='xpath:/html/body', parser_source_url=PAGE,
        parser_evidence={
            'url': {'locator': 'xpath:/html/body/a[3]/@href', 'raw_value': ORIGIN},
            'title': {'locator': 'xpath:/html/body/font', 'raw_value': 'Edition title'},
            'description': {'locator': 'xpath:/html/body/tt[2]', 'raw_value': marker},
            'page_edition_date': {'locator': 'xpath:/html/body/tt[2]', 'raw_value': marker}},
        parser_context_claims=[{'subject_url': PAGE, 'applies_to': 'source_page', 'dateType': 'edition',
            'date': year, 'source_locator': 'xpath:/html/body/tt[2]', 'verification_state': 'publisher_claim'}])
    expected = {'status': 'ok', 'records': [{key: value for key, value in row.items()
                                           if key not in ('rank', 'year_mentions')}]}
    actual = oracle_result(run_rule(RULE, page(marker), PAGE))
    assert canonical(actual) == canonical(expected)
    assert 'date_fields' not in actual['records'][0] and 'source_semantics' not in actual['records'][0]


def test_unfamiliar_edition_marker_requires_new_label():
    assert run_rule(RULE, page('1999 Unreviewed edition class'), PAGE)['status'] == 'failed_contract'


def test_second_origin_prevents_ambiguous_subject_binding():
    result = run_rule(RULE, page('1998 Compilation from', '<a href="https://archive.org/details/other">Other</a>'), PAGE)
    assert result['status'] == 'failed_contract' and result['records'] == []


def test_member_page_is_outside_this_template():
    assert run_rule(RULE, page('1998 Compilation from'), PAGE + '/file.iso')['status'] == 'not_applicable'
