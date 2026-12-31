from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path
from typing import Any, Iterator, Mapping

SCHEMA = "creeperman.material.v1"


def canonical_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def stable_id(*values: Any) -> str:
    return hashlib.sha256(canonical_json(values).encode("utf-8")).hexdigest()


def digest_parts(parts: list[Part] | tuple[Part, ...]) -> str:
    payload = [
        {
            "id": part.id,
            "locator": part.locator,
            "text": part.text,
            "sha256": part.sha256,
        }
        for part in parts
    ]
    return stable_id(payload)


@dataclass(frozen=True)
class Source:
    id: str
    sha256: str
    version: str
    kind: str
    channel: str
    origin_url: str | None
    custodian: str | None
    license: str | None
    extraction_method: str
    metadata: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class Part:
    id: str
    locator: Mapping[str, Any]
    text: str
    sha256: str | None = None


@dataclass(frozen=True)
class Context:
    id: str
    at: Mapping[str, Any]
    years: tuple[int, ...]
    meaning: str
    basis_ref: str | None = None


@dataclass(frozen=True)
class Mention:
    id: str
    part: str
    start: int | None
    end: int | None
    raw: str
    form: str
    website: bool | None
    website_at: Mapping[str, Any] | None
    evidence_type: str
    context_ids: tuple[str, ...]
    tld_basis: str | None = None


@dataclass(frozen=True)
class Material:
    source: Source
    parts: tuple[Part, ...]
    contexts: tuple[Context, ...]
    mentions: tuple[Mention, ...]

    def part(self, part_id: str) -> Part:
        return next(part for part in self.parts if part.id == part_id)

    def context(self, context_id: str) -> Context:
        return next(context for context in self.contexts if context.id == context_id)


@dataclass(frozen=True)
class Verdict:
    id: str
    kind: str
    source: Source
    mention_id: str
    raw: str
    host: str | None
    location: Mapping[str, Any]
    years: tuple[int, ...] = ()
    scope: str | None = None
    missing: tuple[str, ...] = ()
    reason: str | None = None
    normalization: Mapping[str, Any] = field(default_factory=dict)
    evidence: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class CommitResult:
    request_id: str
    verdict_id: str
    status: str
    revision: int
    added: tuple[tuple[str, int], ...] = ()
    covered: tuple[tuple[str, int], ...] = ()
    eed: Decimal = Decimal("0")
    detail: Mapping[str, Any] = field(default_factory=dict)
    replayed: bool = field(default=False, compare=False)

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "verdict_id": self.verdict_id,
            "status": self.status,
            "revision": self.revision,
            "added": [{"host": host, "year": year} for host, year in self.added],
            "covered": [{"host": host, "year": year} for host, year in self.covered],
            "eed": format(self.eed, "f"),
            "detail": dict(self.detail),
        }


def _mapping(value: Any, name: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise ValueError(f"{name} must be an object")
    return value


def _text(data: Mapping[str, Any], key: str, *, required: bool = True) -> str:
    value = data.get(key)
    if value is None and not required:
        return ""
    if not isinstance(value, str) or (required and not value):
        raise ValueError(f"{key} must be a nonempty string")
    return value


def _optional_text(data: Mapping[str, Any], key: str) -> str | None:
    value = data.get(key)
    if value is not None and not isinstance(value, str):
        raise ValueError(f"{key} must be a string or null")
    return value


def _years(value: Any) -> tuple[int, ...]:
    if value is None:
        return ()
    if not isinstance(value, list) or any(type(year) is not int for year in value):
        raise ValueError("years must be an array of integers")
    if any(year < 1 or year > 9999 for year in value):
        raise ValueError("years must contain calendar years")
    return tuple(sorted(set(value)))


def _object_list(value: Any, name: str, *, nonempty: bool = False) -> list[Mapping[str, Any]]:
    if not isinstance(value, list) or (nonempty and not value):
        suffix = "nonempty " if nonempty else ""
        raise ValueError(f"{name} must be a {suffix}array")
    return [_mapping(item, f"{name} item") for item in value]


def parse_material(data: Mapping[str, Any]) -> Material:
    data = _mapping(data, "material document")
    if data.get("schema") != SCHEMA:
        raise ValueError(f"schema must be {SCHEMA}")
    raw_source = _mapping(data.get("material"), "material")
    source = Source(
        id=_text(raw_source, "id"),
        sha256=_text(raw_source, "sha256", required=False),
        version=_text(raw_source, "version"),
        kind=_text(raw_source, "kind"),
        channel=_text(raw_source, "channel"),
        origin_url=_optional_text(raw_source, "origin_url"),
        custodian=_optional_text(raw_source, "custodian"),
        license=_optional_text(raw_source, "license"),
        extraction_method=_text(raw_source, "extraction_method"),
        metadata=_mapping(raw_source.get("metadata", {}), "material.metadata"),
    )
    if source.channel not in {"ordinary", "isc", "common_crawl"}:
        raise ValueError("material.channel must be ordinary, isc, or common_crawl")
    raw_parts = _object_list(data.get("parts"), "parts", nonempty=True)
    parts = tuple(
        Part(
            id=_text(item, "id"),
            locator=_mapping(item.get("locator"), "part.locator"),
            text=_text(item, "text", required=False),
            sha256=_optional_text(item, "sha256"),
        )
        for item in raw_parts
    )
    if len({part.id for part in parts}) != len(parts):
        raise ValueError("part ids must be unique")
    if source.sha256 and source.metadata.get("content_complete"):
        if digest_parts(parts) != source.sha256:
            raise ValueError("material content digest mismatch")
    raw_contexts = _object_list(data.get("contexts", []), "contexts")
    contexts = tuple(
        Context(
            id=_text(item, "id"),
            at=_mapping(item.get("at"), "context.at"),
            years=_years(item.get("years")),
            meaning=_text(item, "meaning"),
            basis_ref=_optional_text(item, "basis_ref"),
        )
        for item in raw_contexts
    )
    if len({context.id for context in contexts}) != len(contexts):
        raise ValueError("context ids must be unique")
    part_ids = {part.id for part in parts}
    context_ids = {context.id for context in contexts}
    raw_mentions = _object_list(data.get("mentions", []), "mentions")
    mentions: list[Mention] = []
    for item in raw_mentions:
        website = item.get("website")
        if website is not None and type(website) is not bool:
            raise ValueError("mention.website must be true, false, or null")
        start = item.get("start")
        end = item.get("end")
        if start is not None and type(start) is not int:
            raise ValueError("mention.start must be an integer or null")
        if end is not None and type(end) is not int:
            raise ValueError("mention.end must be an integer or null")
        if start is not None and start < 0:
            raise ValueError("mention.start must be nonnegative")
        if start is not None and end is not None and end < start:
            raise ValueError("mention.end must not precede mention.start")
        mention_contexts = item.get("context_ids", [])
        if not isinstance(mention_contexts, list) or any(not isinstance(value, str) for value in mention_contexts):
            raise ValueError("mention.context_ids must be an array of strings")
        mention = Mention(
            id=_text(item, "id"),
            part=_text(item, "part"),
            start=start,
            end=end,
            raw=_text(item, "raw"),
            form=_text(item, "form"),
            website=website,
            website_at=(
                _mapping(item["website_at"], "mention.website_at")
                if item.get("website_at") is not None
                else None
            ),
            evidence_type=_text(item, "evidence_type"),
            context_ids=tuple(mention_contexts),
            tld_basis=_optional_text(item, "tld_basis"),
        )
        if mention.part not in part_ids:
            raise ValueError(f"unknown mention part: {mention.part}")
        if any(context_id not in context_ids for context_id in mention.context_ids):
            raise ValueError(f"unknown mention context in {mention.id}")
        mentions.append(mention)
    if len({mention.id for mention in mentions}) != len(mentions):
        raise ValueError("mention ids must be unique")
    return Material(source=source, parts=parts, contexts=contexts, mentions=tuple(mentions))


def load_material(path: str | Path) -> Material:
    with Path(path).open("r", encoding="utf-8") as source:
        data = json.load(source)
    return parse_material(_mapping(data, "material document"))


def iter_host_years(verdicts: list[Verdict]) -> Iterator[tuple[str, int]]:
    for verdict in verdicts:
        if verdict.kind == "annual" and verdict.host:
            for year in verdict.years:
                yield verdict.host, year
