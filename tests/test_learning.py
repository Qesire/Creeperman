from __future__ import annotations

import unittest
from dataclasses import replace

from creeperman.learning import LearningRegistry, Sample
from creeperman.model import Context, Material, Mention, Part, Source, Verdict
from tests.support import acceptance


def annual(
    material: Material,
    *,
    host: str | None = None,
    years: tuple[int, ...] | None = None,
    page: int = 1,
) -> Verdict:
    mention = material.mentions[0]
    context = material.contexts[0]
    return Verdict(
        id=f"annual:{material.source.id}:{mention.id}",
        kind="annual",
        source=material.source,
        mention_id=mention.id,
        raw=mention.raw,
        host=host if host is not None else mention.raw.lower(),
        location={"page": page},
        years=years if years is not None else context.years,
        evidence={"method": "offline-test"},
    )


def material(
    name: str,
    *,
    version: str = "v1",
    host: str = "alpha.org",
    year: int = 1999,
    website: bool = True,
    form: str = "bare",
    evidence_type: str = "website_listing",
    kind: str = "magazine",
    case: str = "",
) -> Material:
    source = Source(
        id=name,
        sha256="",
        version=version,
        kind=kind,
        channel="ordinary",
        origin_url=None,
        custodian="offline-test",
        license=None,
        extraction_method="manual-test",
        metadata={"case": case},
    )
    return Material(
        source=source,
        parts=(Part(id="p1", locator={"page": 1}, text=f"{host}\n{name}"),),
        contexts=(
            Context(
                id="c1",
                at={"page": 1},
                years=(year,),
                meaning="issue-date",
            ),
        ),
        mentions=(
            Mention(
                id="m1",
                part="p1",
                start=0,
                end=len(host),
                raw=host,
                form=form,
                website=website,
                website_at={"page": 1} if website else None,
                evidence_type=evidence_type,
                context_ids=("c1",),
            ),
        ),
    )


def sample(name: str, **kwargs) -> Sample:
    item = material(name, **kwargs)
    expected = (annual(item),) if item.mentions[0].website else ()
    return Sample(item, expected)


def structured_reader(item: Material, parameters):
    forms = set(parameters["forms"])
    evidence_types = set(parameters["evidence_types"])
    for mention in item.mentions:
        if (
            not mention.website
            or mention.form not in forms
            or mention.evidence_type not in evidence_types
        ):
            continue
        years = tuple(
            sorted(
                {
                    year
                    for context_id in mention.context_ids
                    for year in item.context(context_id).years
                }
            )
        )
        if years:
            yield annual(item, years=years)


def structured_fitter(samples: tuple[Sample, ...]):
    mentions = [
        mention
        for item in samples
        for mention in item.material.mentions
        if mention.website
    ]
    return {
        "forms": sorted({mention.form for mention in mentions}),
        "evidence_types": sorted({mention.evidence_type for mention in mentions}),
    }


def registry(
    *,
    reader=structured_reader,
    fitter=structured_fitter,
    cross_version: bool = False,
):
    learning = LearningRegistry()
    learning.register("structured", fitter=fitter, reader=reader)
    training = sample("training", host="training.org")
    rule = learning.fit(
        "structured",
        "1",
        [training],
        scope={"kind": "magazine"},
        cross_version=cross_version,
    )
    return learning, training, rule


def validated(cross_version: bool = False, evaluation_version: str = "v1"):
    learning, training, rule = registry(cross_version=cross_version)
    holdout = sample("holdout", version=evaluation_version, host="holdout.org")
    negative = sample(
        "negative",
        version=evaluation_version,
        host="negative.org",
        website=False,
        evidence_type="communication",
    )
    report = learning.validate(rule.rule_id, holdout=[holdout], negative=[negative])
    return learning, rule, holdout, negative, report


class LearningTests(unittest.TestCase):
    @acceptance("D03")
    def test_fit_uses_only_training_and_activation_requires_validation(self):
        seen = []

        def capturing_fitter(samples):
            seen.append(tuple(item.material.source.id for item in samples))
            return structured_fitter(samples)

        learning, training, rule = registry(fitter=capturing_fitter)
        holdout = sample("holdout", host="holdout.org")
        negative = sample(
            "negative", host="negative.org", website=False, evidence_type="communication"
        )
        self.assertEqual([("training",)], seen)
        with self.assertRaises(RuntimeError):
            learning.activate(rule.rule_id)
        report = learning.validate(rule.rule_id, holdout=[holdout], negative=[negative])
        self.assertTrue(report.passed)
        self.assertEqual((1, 1, 1), (report.expected, report.predicted, report.matched))
        self.assertEqual([("training",)], seen)
        learning.activate(rule.rule_id)

    @acceptance("D03")
    def test_validation_requires_nonempty_disjoint_holdout_and_negative(self):
        learning, training, rule = registry()
        holdout = sample("holdout", host="holdout.org")
        negative = sample(
            "negative", host="negative.org", website=False, evidence_type="communication"
        )
        with self.assertRaises(ValueError):
            learning.validate(rule.rule_id, holdout=[], negative=[negative])
        with self.assertRaises(ValueError):
            learning.validate(rule.rule_id, holdout=[holdout], negative=[])
        with self.assertRaises(ValueError):
            learning.validate(rule.rule_id, holdout=[training], negative=[negative])
        with self.assertRaises(ValueError):
            learning.validate(
                rule.rule_id,
                holdout=[holdout],
                negative=[Sample(holdout.material)],
            )
        with self.assertRaises(ValueError):
            learning.validate(rule.rule_id, holdout=[negative], negative=[sample("n2", website=False)])

        cloned = replace(
            training.material,
            source=replace(training.material.source, id="cloned-training"),
        )
        with self.assertRaises(ValueError):
            learning.validate(
                rule.rule_id,
                holdout=[Sample(cloned, (annual(cloned),))],
                negative=[negative],
            )
        with self.assertRaises(RuntimeError):
            learning.activate(rule.rule_id)

    @acceptance("D03")
    def test_validation_separates_all_extraction_errors(self):
        def faulty_reader(item: Material, parameters):
            case = item.source.metadata["case"]
            if case == "missing":
                return ()
            if case == "false_positive":
                return (annual(item),)
            if case == "wrong_host":
                return (annual(item, host="wrong.org"),)
            if case == "wrong_location":
                return (annual(item, page=2),)
            if case == "wrong_year":
                return (annual(item, years=(2000,)),)
            return tuple(structured_reader(item, parameters))

        learning, _, rule = registry(reader=faulty_reader)
        holdout = [sample(case, case=case) for case in ("missing", "wrong_host", "wrong_location", "wrong_year")]
        negative = sample("negative", case="false_positive", website=False)
        report = learning.validate(rule.rule_id, holdout=holdout, negative=[negative])
        self.assertFalse(report.passed)
        self.assertEqual(
            {"missing", "false_positive", "wrong_host", "wrong_location", "wrong_year"},
            {issue.kind for issue in report.issues},
        )
        with self.assertRaises(RuntimeError):
            learning.activate(rule.rule_id)

    @acceptance("D03")
    def test_cross_version_claim_controls_validation_and_application(self):
        learning, _, rule = registry()
        new_holdout = sample("new-holdout", version="v2")
        new_negative = sample("new-negative", version="v2", website=False)
        with self.assertRaises(ValueError):
            learning.validate(rule.rule_id, holdout=[new_holdout], negative=[new_negative])
        report = learning.validate(
            rule.rule_id,
            holdout=[sample("same-holdout")],
            negative=[sample("same-negative", website=False)],
        )
        self.assertFalse(report.cross_version_checked)
        learning.activate(rule.rule_id)
        with self.assertRaises(RuntimeError):
            learning.apply(rule.rule_id, material("new-item", version="v2"))

        cross, _, cross_rule = registry(cross_version=True)
        with self.assertRaises(ValueError):
            cross.validate(
                cross_rule.rule_id,
                holdout=[sample("cross-same")],
                negative=[sample("cross-same-negative", website=False)],
            )
        cross_report = cross.validate(
            cross_rule.rule_id,
            holdout=[new_holdout],
            negative=[new_negative],
        )
        self.assertTrue(cross_report.cross_version_checked)
        cross.activate(cross_rule.rule_id)
        interpreted = cross.apply(cross_rule.rule_id, material("v3-item", version="v3"))
        self.assertEqual("v3", interpreted.source_version)

    @acceptance("S07")
    def test_activation_is_idempotent_and_revoke_requires_new_validation(self):
        learning, rule, holdout, negative, report = validated()
        self.assertTrue(report.passed)
        first = learning.activate(rule.rule_id)
        self.assertIs(first, learning.activate(rule.rule_id))
        self.assertEqual(1, len(learning.activation_history(rule.rule_id)))
        adopted = learning.apply(rule.rule_id, material("before-revoke"))
        learning.revoke(rule.rule_id, "reader regression")
        with self.assertRaises(RuntimeError):
            learning.apply(rule.rule_id, material("after-revoke"))
        with self.assertRaises(RuntimeError):
            learning.activate(rule.rule_id)
        self.assertEqual((adopted,), learning.interpretation_history(rule.rule_id))

        second_report = learning.validate(
            rule.rule_id, holdout=[holdout], negative=[negative]
        )
        self.assertTrue(second_report.passed)
        second = learning.activate(rule.rule_id)
        self.assertNotEqual(first.activation_id, second.activation_id)
        self.assertEqual(2, len(learning.activation_history(rule.rule_id)))
        learning.apply(rule.rule_id, material("after-revalidation"))

    @acceptance("D11", "S07")
    def test_impact_review_is_limited_to_actual_version_dependencies(self):
        learning, rule, holdout, negative, _ = validated()
        learning.activate(rule.rule_id)
        old_interpretation = learning.apply(rule.rule_id, material("old-dependent"))
        independent = annual(material("independent-evidence"))
        independent_decisions = (independent,)

        second_rule = learning.fit(
            "structured",
            "2",
            [sample("training", host="training.org")],
            scope={"kind": "magazine"},
        )
        second_report = learning.validate(
            second_rule.rule_id, holdout=[holdout], negative=[negative]
        )
        self.assertTrue(second_report.passed)
        learning.activate(second_rule.rule_id)
        new_interpretation = learning.apply(second_rule.rule_id, material("new-dependent"))

        learning.revoke(rule.rule_id, "superseded")
        old_review = learning.review_impacts(rule.rule_id)
        new_review = learning.review_impacts(second_rule.rule_id)
        self.assertEqual((old_interpretation.interpretation_id,), old_review.interpretation_ids)
        self.assertEqual((new_interpretation.interpretation_id,), new_review.interpretation_ids)
        self.assertNotIn(independent.id, old_review.verdict_ids)
        self.assertEqual((independent,), independent_decisions)
        self.assertEqual(
            old_interpretation.verdicts,
            learning.interpretation_history(rule.rule_id)[0].verdicts,
        )

    @acceptance("D11")
    def test_changed_date_context_never_reuses_a_stale_interpretation(self):
        learning, rule, _, _, _ = validated()
        learning.activate(rule.rule_id)
        first = learning.apply(rule.rule_id, material("dated", year=1999))
        changed = learning.apply(rule.rule_id, material("dated", year=2000))

        self.assertNotEqual(first.interpretation_id, changed.interpretation_id)
        self.assertEqual((1999,), first.verdicts[0].years)
        self.assertEqual((2000,), changed.verdicts[0].years)
        self.assertEqual(2, len(learning.interpretation_history(rule.rule_id)))

    @acceptance("D03", "D11")
    def test_scope_version_identity_and_reader_outputs_are_strict(self):
        learning, training, rule = registry()
        out_of_scope = sample("book", kind="book")
        negative = sample("negative", website=False)
        with self.assertRaises(ValueError):
            learning.validate(rule.rule_id, holdout=[out_of_scope], negative=[negative])
        with self.assertRaises(ValueError):
            learning.fit("structured", "1", [training, sample("more-training")])

        malformed = LearningRegistry()
        malformed.register("bad", fitter=lambda samples: [], reader=structured_reader)
        with self.assertRaises(ValueError):
            malformed.fit("bad", "1", [training])

        bad_reader = LearningRegistry()
        bad_reader.register("bad", fitter=structured_fitter, reader=lambda item, parameters: [object()])
        bad_rule = bad_reader.fit("bad", "1", [training])
        with self.assertRaises(ValueError):
            bad_reader.validate(
                bad_rule.rule_id,
                holdout=[sample("holdout")],
                negative=[negative],
            )

    @acceptance("S07")
    def test_apply_is_idempotent_only_while_adopted(self):
        learning, rule, _, _, _ = validated()
        learning.activate(rule.rule_id)
        item = material("repeatable")
        first = learning.apply(rule.rule_id, item)
        self.assertIs(first, learning.apply(rule.rule_id, item))
        self.assertEqual(1, len(learning.interpretation_history(rule.rule_id)))
        learning.revoke(rule.rule_id, "stop new adoption")
        with self.assertRaises(RuntimeError):
            learning.apply(rule.rule_id, item)
        self.assertEqual(first.verdicts, learning.interpretation_history(rule.rule_id)[0].verdicts)


if __name__ == "__main__":
    unittest.main()
