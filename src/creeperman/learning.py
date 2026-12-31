from __future__ import annotations

import json
import math
from collections.abc import Callable, Iterable, Mapping
from dataclasses import asdict, dataclass, field
from types import MappingProxyType
from typing import Any

from .model import Material, Verdict, stable_id


def _text(value: Any, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} must be a nonempty string")
    return value


def _json_value(value: Any, name: str) -> Any:
    if value is None or isinstance(value, (str, bool)):
        return value
    if type(value) is int:
        return value
    if type(value) is float:
        if not math.isfinite(value):
            raise ValueError(f"{name} must contain finite numbers")
        return value
    if isinstance(value, Mapping):
        result = {}
        for key, item in value.items():
            if not isinstance(key, str):
                raise ValueError(f"{name} keys must be strings")
            result[key] = _json_value(item, f"{name}.{key}")
        return result
    if isinstance(value, (list, tuple)):
        return [_json_value(item, name) for item in value]
    raise ValueError(f"{name} must contain only JSON values")


def _freeze(value: Any) -> Any:
    if isinstance(value, Mapping):
        return MappingProxyType({key: _freeze(item) for key, item in value.items()})
    if isinstance(value, list):
        return tuple(_freeze(item) for item in value)
    return value


def _thaw(value: Any) -> Any:
    if isinstance(value, Mapping):
        return {key: _thaw(item) for key, item in value.items()}
    if isinstance(value, tuple):
        return [_thaw(item) for item in value]
    return value


def _material_ids(material: Material) -> tuple[str, str]:
    # Reading depends on contexts and mentions as well as bytes in parts.  Keep
    # source identity/version out of the content fingerprint so an alias cannot
    # make training data look independent, but never reuse an interpretation
    # after date-bearing context or mention relationships change.
    document = asdict(material)
    document["source"].pop("id")
    document["source"].pop("version")
    content_id = stable_id("learning-content", document)
    material_id = stable_id(
        "learning-material",
        material.source.id,
        material.source.version,
        content_id,
    )
    return material_id, content_id


def _validate_verdict(material: Material, verdict: Verdict) -> None:
    if not isinstance(verdict, Verdict):
        raise ValueError("reader output and labels must contain Verdict instances")
    if (
        verdict.source.id != material.source.id
        or verdict.source.version != material.source.version
    ):
        raise ValueError("verdict source must match its material")
    if verdict.kind == "annual":
        if not isinstance(verdict.host, str) or not verdict.host:
            raise ValueError("annual verdicts must have a nonempty host")
        if not verdict.years:
            raise ValueError("annual verdicts must have at least one year")


@dataclass(frozen=True)
class Sample:
    material: Material
    expected: tuple[Verdict, ...] = ()

    def __post_init__(self) -> None:
        if not isinstance(self.material, Material):
            raise ValueError("sample.material must be a Material")
        try:
            expected = tuple(self.expected)
        except TypeError as error:
            raise ValueError("sample.expected must be an iterable of Verdicts") from error
        for verdict in expected:
            _validate_verdict(self.material, verdict)
        object.__setattr__(self, "expected", expected)


@dataclass(frozen=True)
class ReadingRule:
    rule_id: str
    name: str
    version: str
    parameters: Mapping[str, Any]
    scope: Mapping[str, str]
    cross_version: bool
    training_ids: tuple[str, ...]
    training_versions: tuple[str, ...]


@dataclass(frozen=True)
class ValidationIssue:
    kind: str
    material_id: str
    expected: Mapping[str, Any] | None = None
    actual: Mapping[str, Any] | None = None


@dataclass(frozen=True)
class ValidationReport:
    report_id: str
    rule_id: str
    sequence: int
    passed: bool
    holdout_ids: tuple[str, ...]
    negative_ids: tuple[str, ...]
    evaluation_versions: tuple[str, ...]
    cross_version_checked: bool
    expected: int
    predicted: int
    matched: int
    issues: tuple[ValidationIssue, ...]


@dataclass(frozen=True)
class Activation:
    activation_id: str
    rule_id: str
    validation_id: str
    sequence: int


@dataclass(frozen=True)
class Revocation:
    revocation_id: str
    rule_id: str
    reason: str
    sequence: int


@dataclass(frozen=True)
class Interpretation:
    interpretation_id: str
    rule_id: str
    rule_version: str
    material_id: str
    source_id: str
    source_version: str
    verdicts: tuple[Verdict, ...]
    sequence: int


@dataclass(frozen=True)
class ImpactReview:
    review_id: str
    rule_id: str
    sequence: int
    interpretation_ids: tuple[str, ...]
    material_ids: tuple[str, ...]
    verdict_ids: tuple[str, ...]


@dataclass(frozen=True)
class _Definition:
    fitter: Callable[[tuple[Sample, ...]], Mapping[str, Any]]
    reader: Callable[[Material, Mapping[str, Any]], Iterable[Verdict]]


@dataclass
class _RuleState:
    definition: _Definition
    rule: ReadingRule
    training_content_ids: frozenset[str]
    reports: list[ValidationReport] = field(default_factory=list)
    activations: list[Activation] = field(default_factory=list)
    revocations: list[Revocation] = field(default_factory=list)
    reviews: list[ImpactReview] = field(default_factory=list)
    interpretations: dict[str, Interpretation] = field(default_factory=dict)
    active: Activation | None = None
    approved_versions: frozenset[str] = frozenset()


class LearningRegistry:
    def __init__(self) -> None:
        self._definitions: dict[str, _Definition] = {}
        self._rules: dict[str, _RuleState] = {}
        self._sequence = 0

    def _next(self) -> int:
        self._sequence += 1
        return self._sequence

    def _state(self, rule_id: str) -> _RuleState:
        _text(rule_id, "rule_id")
        try:
            return self._rules[rule_id]
        except KeyError as error:
            raise ValueError(f"unknown rule: {rule_id}") from error

    @staticmethod
    def _samples(
        values: Iterable[Sample], name: str, *, allow_empty: bool = False
    ) -> tuple[Sample, ...]:
        try:
            samples = tuple(values)
        except TypeError as error:
            raise ValueError(f"{name} must be an iterable of Samples") from error
        if not samples and not allow_empty:
            raise ValueError(f"{name} must not be empty")
        if any(not isinstance(sample, Sample) for sample in samples):
            raise ValueError(f"{name} must contain only Samples")
        material_ids = [_material_ids(sample.material)[0] for sample in samples]
        if len(set(material_ids)) != len(material_ids):
            raise ValueError(f"{name} contains duplicate materials")
        return samples

    @staticmethod
    def _scope(scope: Mapping[str, str] | None) -> dict[str, str]:
        if scope is None:
            return {}
        if not isinstance(scope, Mapping):
            raise ValueError("scope must be an object")
        allowed = {"kind", "channel", "source_id"}
        result = {}
        for key, value in scope.items():
            if key not in allowed:
                raise ValueError(f"unknown scope key: {key}")
            result[key] = _text(value, f"scope.{key}")
        if "channel" in result and result["channel"] not in {
            "ordinary",
            "isc",
            "common_crawl",
        }:
            raise ValueError("scope.channel is invalid")
        return result

    @staticmethod
    def _in_scope(rule: ReadingRule, material: Material) -> bool:
        values = {
            "kind": material.source.kind,
            "channel": material.source.channel,
            "source_id": material.source.id,
        }
        return all(values[key] == value for key, value in rule.scope.items())

    def register(
        self,
        name: str,
        *,
        fitter: Callable[[tuple[Sample, ...]], Mapping[str, Any]],
        reader: Callable[[Material, Mapping[str, Any]], Iterable[Verdict]],
    ) -> None:
        name = _text(name, "name")
        if not callable(fitter) or not callable(reader):
            raise ValueError("fitter and reader must be callable")
        definition = _Definition(fitter=fitter, reader=reader)
        existing = self._definitions.get(name)
        if existing is not None and existing != definition:
            raise ValueError(f"reader name is already registered: {name}")
        self._definitions[name] = definition

    def fit(
        self,
        name: str,
        version: str,
        training: Iterable[Sample],
        *,
        scope: Mapping[str, str] | None = None,
        cross_version: bool = False,
    ) -> ReadingRule:
        name = _text(name, "name")
        version = _text(version, "version")
        if type(cross_version) is not bool:
            raise ValueError("cross_version must be a boolean")
        try:
            definition = self._definitions[name]
        except KeyError as error:
            raise ValueError(f"unregistered reader: {name}") from error
        samples = self._samples(training, "training")
        clean_scope = self._scope(scope)
        raw_parameters = definition.fitter(samples)
        if not isinstance(raw_parameters, Mapping):
            raise ValueError("fitter must return a parameter object")
        parameters = _json_value(raw_parameters, "parameters")
        ids = [_material_ids(sample.material) for sample in samples]
        training_ids = tuple(sorted(material_id for material_id, _ in ids))
        training_versions = tuple(sorted({sample.material.source.version for sample in samples}))
        rule_id = stable_id(
            "learning-rule",
            name,
            version,
            parameters,
            clean_scope,
            cross_version,
            training_ids,
        )
        rule = ReadingRule(
            rule_id=rule_id,
            name=name,
            version=version,
            parameters=_freeze(parameters),
            scope=MappingProxyType(clean_scope),
            cross_version=cross_version,
            training_ids=training_ids,
            training_versions=training_versions,
        )
        for existing in self._rules.values():
            if existing.rule.name == name and existing.rule.version == version:
                if existing.rule.rule_id != rule_id:
                    raise ValueError("the same reader name and version cannot be redefined")
                return existing.rule
        self._rules[rule_id] = _RuleState(
            definition=definition,
            rule=rule,
            training_content_ids=frozenset(content_id for _, content_id in ids),
        )
        return rule

    def _predict(self, state: _RuleState, material: Material) -> tuple[Verdict, ...]:
        try:
            verdicts = tuple(
                state.definition.reader(material, _thaw(state.rule.parameters))
            )
        except TypeError as error:
            raise ValueError("reader must return an iterable of Verdicts") from error
        for verdict in verdicts:
            _validate_verdict(material, verdict)
        return verdicts

    @staticmethod
    def _projection(verdict: Verdict) -> dict[str, Any]:
        return {
            "host": verdict.host,
            "location": _json_value(verdict.location, "verdict.location"),
            "years": list(verdict.years),
        }

    @staticmethod
    def _key(verdict: Verdict) -> tuple[Any, ...]:
        return (
            verdict.host,
            json.dumps(verdict.location, ensure_ascii=False, sort_keys=True),
            verdict.years,
        )

    def _compare(
        self,
        material: Material,
        expected: tuple[Verdict, ...],
        actual: tuple[Verdict, ...],
    ) -> tuple[int, list[ValidationIssue]]:
        material_id = _material_ids(material)[0]
        expected_left = [item for item in expected if item.kind == "annual"]
        actual_left = [item for item in actual if item.kind == "annual"]
        unmatched_expected = []
        matched = 0
        for wanted in expected_left:
            found = next(
                (
                    index
                    for index, candidate in enumerate(actual_left)
                    if self._key(candidate) == self._key(wanted)
                ),
                None,
            )
            if found is None:
                unmatched_expected.append(wanted)
            else:
                actual_left.pop(found)
                matched += 1
        expected_left = unmatched_expected
        issues: list[ValidationIssue] = []

        def pair(kind: str, same: Callable[[Verdict, Verdict], bool]) -> None:
            nonlocal expected_left, actual_left
            remaining = []
            for wanted in expected_left:
                found = next(
                    (
                        index
                        for index, candidate in enumerate(actual_left)
                        if same(wanted, candidate)
                    ),
                    None,
                )
                if found is None:
                    remaining.append(wanted)
                else:
                    candidate = actual_left.pop(found)
                    issues.append(
                        ValidationIssue(
                            kind=kind,
                            material_id=material_id,
                            expected=self._projection(wanted),
                            actual=self._projection(candidate),
                        )
                    )
            expected_left = remaining

        pair(
            "wrong_host",
            lambda wanted, candidate: wanted.host != candidate.host
            and wanted.location == candidate.location
            and wanted.years == candidate.years,
        )
        pair(
            "wrong_location",
            lambda wanted, candidate: wanted.host == candidate.host
            and wanted.location != candidate.location
            and wanted.years == candidate.years,
        )
        pair(
            "wrong_year",
            lambda wanted, candidate: wanted.host == candidate.host
            and wanted.location == candidate.location
            and wanted.years != candidate.years,
        )
        issues.extend(
            ValidationIssue(
                kind="missing",
                material_id=material_id,
                expected=self._projection(wanted),
            )
            for wanted in expected_left
        )
        issues.extend(
            ValidationIssue(
                kind="false_positive",
                material_id=material_id,
                actual=self._projection(candidate),
            )
            for candidate in actual_left
        )
        return matched, issues

    def validate(
        self,
        rule_id: str,
        *,
        holdout: Iterable[Sample],
        negative: Iterable[Sample],
    ) -> ValidationReport:
        state = self._state(rule_id)
        rule = state.rule
        holdout_samples = self._samples(holdout, "holdout")
        negative_samples = self._samples(negative, "negative")
        if any(sample.expected for sample in negative_samples):
            raise ValueError("negative samples must have empty expected labels")
        if not any(
            verdict.kind == "annual"
            for sample in holdout_samples
            for verdict in sample.expected
        ):
            raise ValueError("holdout must contain at least one annual label")
        train_contents = state.training_content_ids
        seen_contents: set[str] = set()
        for sample in (*holdout_samples, *negative_samples):
            material_id, content_id = _material_ids(sample.material)
            if material_id in rule.training_ids or content_id in train_contents:
                raise ValueError("validation materials must not participate in fitting")
            if content_id in seen_contents:
                raise ValueError("holdout and negative materials must be independent")
            seen_contents.add(content_id)
            if not self._in_scope(rule, sample.material):
                raise ValueError("validation material is outside the rule scope")
        evaluation_versions = tuple(
            sorted(
                {
                    sample.material.source.version
                    for sample in (*holdout_samples, *negative_samples)
                }
            )
        )
        if rule.cross_version:
            if not any(
                sample.material.source.version not in rule.training_versions
                for sample in holdout_samples
            ):
                raise ValueError("a cross-version claim requires a new-version holdout")
        else:
            unseen = set(evaluation_versions) - set(rule.training_versions)
            if unseen:
                raise ValueError("same-version validation cannot use unseen versions")
        expected_count = 0
        predicted_count = 0
        matched_count = 0
        issues: list[ValidationIssue] = []
        for sample in (*holdout_samples, *negative_samples):
            actual = self._predict(state, sample.material)
            expected_count += sum(item.kind == "annual" for item in sample.expected)
            predicted_count += sum(item.kind == "annual" for item in actual)
            matched, sample_issues = self._compare(
                sample.material, sample.expected, actual
            )
            matched_count += matched
            issues.extend(sample_issues)
        sequence = self._next()
        holdout_ids = tuple(_material_ids(sample.material)[0] for sample in holdout_samples)
        negative_ids = tuple(_material_ids(sample.material)[0] for sample in negative_samples)
        report = ValidationReport(
            report_id=stable_id("learning-validation", rule_id, sequence),
            rule_id=rule_id,
            sequence=sequence,
            passed=not issues,
            holdout_ids=holdout_ids,
            negative_ids=negative_ids,
            evaluation_versions=evaluation_versions,
            cross_version_checked=rule.cross_version,
            expected=expected_count,
            predicted=predicted_count,
            matched=matched_count,
            issues=tuple(issues),
        )
        state.reports.append(report)
        return report

    def activate(self, rule_id: str) -> Activation:
        state = self._state(rule_id)
        if state.active is not None:
            return state.active
        if not state.reports or not state.reports[-1].passed:
            raise RuntimeError("activation requires a passing independent validation")
        report = state.reports[-1]
        if state.revocations and report.sequence < state.revocations[-1].sequence:
            raise RuntimeError("a revoked rule must be validated again before activation")
        sequence = self._next()
        activation = Activation(
            activation_id=stable_id("learning-activation", rule_id, sequence),
            rule_id=rule_id,
            validation_id=report.report_id,
            sequence=sequence,
        )
        state.activations.append(activation)
        state.active = activation
        state.approved_versions = frozenset(
            (*state.rule.training_versions, *report.evaluation_versions)
        )
        return activation

    def revoke(self, rule_id: str, reason: str) -> Revocation:
        state = self._state(rule_id)
        reason = _text(reason, "reason")
        if state.active is None and state.revocations:
            return state.revocations[-1]
        sequence = self._next()
        revocation = Revocation(
            revocation_id=stable_id("learning-revocation", rule_id, sequence),
            rule_id=rule_id,
            reason=reason,
            sequence=sequence,
        )
        state.revocations.append(revocation)
        state.active = None
        state.approved_versions = frozenset()
        return revocation

    def apply(self, rule_id: str, material: Material) -> Interpretation:
        state = self._state(rule_id)
        if not isinstance(material, Material):
            raise ValueError("material must be a Material")
        if state.active is None:
            raise RuntimeError("a revoked or inactive rule cannot interpret materials")
        if not self._in_scope(state.rule, material):
            raise ValueError("material is outside the rule scope")
        if (
            not state.rule.cross_version
            and material.source.version not in state.approved_versions
        ):
            raise RuntimeError("material version was not covered by fitting and validation")
        material_id = _material_ids(material)[0]
        existing = state.interpretations.get(material_id)
        if existing is not None:
            return existing
        verdicts = self._predict(state, material)
        sequence = self._next()
        interpretation = Interpretation(
            interpretation_id=stable_id("learning-interpretation", rule_id, material_id),
            rule_id=rule_id,
            rule_version=state.rule.version,
            material_id=material_id,
            source_id=material.source.id,
            source_version=material.source.version,
            verdicts=verdicts,
            sequence=sequence,
        )
        state.interpretations[material_id] = interpretation
        return interpretation

    def review_impacts(self, rule_id: str) -> ImpactReview:
        state = self._state(rule_id)
        dependents = tuple(
            sorted(state.interpretations.values(), key=lambda item: item.interpretation_id)
        )
        sequence = self._next()
        review = ImpactReview(
            review_id=stable_id("learning-review", rule_id, sequence),
            rule_id=rule_id,
            sequence=sequence,
            interpretation_ids=tuple(item.interpretation_id for item in dependents),
            material_ids=tuple(item.material_id for item in dependents),
            verdict_ids=tuple(
                verdict.id for item in dependents for verdict in item.verdicts
            ),
        )
        state.reviews.append(review)
        return review

    def get_rule(self, rule_id: str) -> ReadingRule:
        return self._state(rule_id).rule

    def validation_history(self, rule_id: str) -> tuple[ValidationReport, ...]:
        return tuple(self._state(rule_id).reports)

    def activation_history(self, rule_id: str) -> tuple[Activation, ...]:
        return tuple(self._state(rule_id).activations)

    def revocation_history(self, rule_id: str) -> tuple[Revocation, ...]:
        return tuple(self._state(rule_id).revocations)

    def interpretation_history(self, rule_id: str) -> tuple[Interpretation, ...]:
        return tuple(self._state(rule_id).interpretations.values())

    def review_history(self, rule_id: str) -> tuple[ImpactReview, ...]:
        return tuple(self._state(rule_id).reviews)
