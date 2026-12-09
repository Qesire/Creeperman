# Discmaster edition origin candidate

This candidate extracts the Archive.org origin linked by one Discmaster
edition catalogue page. It uses previously captured HTML; authoring and replay
make no HTTP requests. The rule is not activated in a production database and
does not replace the existing native Discmaster adapter.

## Output contract

The rule is limited to the exact host `discmaster.textfiles.com` and the full
path template `/browse/{integer}`. Nested ISO and member paths do not match.
It returns one `collection_record` with:

- `identity` and `url`: the catalogue's unique direct Archive.org details link;
- `title`: the edition heading inside that catalogue's body;
- `description`: the edition marker as printed in the catalogue;
- `parser_context_claims`: an `edition` claim derived by an explicit lookup of
  the observed marker, with `subject_url` set to the responding Discmaster
  page and `applies_to: source_page`; the original marker remains in
  `parser_evidence.page_edition_date`;
- the response URL, item locator and exact URL/title/date field locators.

The Discmaster page and the linked Archive.org collection are different
objects. The date describes the edition represented on the Discmaster page;
the Archive.org item may hold several discs. Version 2 therefore stores that
date only as source-page context. It does not add target `date_fields` or use
the page date to generate the linked collection's `source_semantics`.
Assigning a collection or member a period still requires evidence about that
specific object. Historical qualification remains `not_evaluated` and
`historical_year_verified` remains false.

The first candidate passed exact labeled replay but attached this edition
date to the linked collection. Semantic review found that subject mismatch.
Version 2 corrects the output contract and independently relabels the replay;
matching a reference output alone does not establish the reference's meaning.

The item selector requires exactly one direct link beginning with
`https://archive.org/details/`, at the observed third direct-anchor position.
All field selectors remain relative to the selected body. The finite date
lookup accepts only `1998 Compilation from` and `1997 Magazine - Coverdisc`.
An unfamiliar marker, missing field, extra origin link or changed anchor
position fails the contract and requires a new labeled example. ISO row dates
and years inside Archive.org identifiers are not used for this edition claim.

## Recorded training provenance

Two existing response bodies, captured in the 2026-12-06 recovery work, were
read and labeled for this rule. Their bytes match the existing acquisition
receipts. Original HTML is not redistributed in this example directory.

| Training page | Source URL | Bytes | Existing SHA-256 |
|---|---|---:|---|
| DOKAN 1 | <https://discmaster.textfiles.com/browse/4457> | 4,437 | `55979409754c880b776f12fe83b462e15435669eb6d8f09316a2c88b5d45b8da` |
| Cool Page Magazine 14 | <https://discmaster.textfiles.com/browse/6913> | 4,179 | `9ab34ab61183c45ecb9509b4fa00570001a123bc59737ab042500b26b26b73c2` |

Private working material is prepared at
`work/parser-factory-recorded/train/corpus.json`; it declares
`corpus_kind: recorded`. Expected rows were hand-labeled from the page text
and DOM locations and normalized with `source_frontier.resource`. They were
not copied from this rule's output. The accompanying private provenance file
records the source receipt paths and the label construction method.

## Evaluation boundary

A separate reviewer labels a third recorded edition page. During the earlier
inventory of available material, the rule author saw a short header excerpt
and date matches from that third page. The author does not read its full HTML
or its labels during rule construction. This is an independently labeled
recorded replay, not a claim of a completely unseen hold-out or an estimate of
accuracy on unknown Discmaster pages. The release evaluator must keep the
third page's labels outside the authoring packet and record this disclosure
with the replay receipt.

Use the parser factory's normal `evaluate` and `compile` commands with the
private training corpus and the reviewer's separate hold-out manifest. A
passing replay permits an inspectable candidate build; production activation
remains a separate operation. Runtime extraction is deterministic Python and
lxml with no model or network call.
