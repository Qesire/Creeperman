from __future__ import annotations

import hashlib
import ipaddress
import json
import re
from functools import lru_cache
from importlib import resources
from typing import Any, Iterable, Iterator, Mapping
from urllib.parse import urlsplit

from .model import Material, Mention, Part, Verdict, stable_id

_REFERENCE_RESOURCE = "data/tlds-1996-2001.txt"
_CANDIDATE_SCOPES = {
    "ordinary": "active",
    "isc": "isc_raw",
    "common_crawl": "common_crawl_review",
}
_URL_FORMS = {"url", "uri", "link", "href"}
_EMAIL_FORMS = {"email", "mail"}
_BARE_FORMS = {"bare", "host", "hostname", "text"}
_SENTENCE_PUNCTUATION = ".,;:!?"

# Alternation is intentional: a URL or email is consumed as one occurrence, so
# its path, local part, and host are not rediscovered as separate bare names.
_AUTO_RE = re.compile(
    r"(?P<url>[A-Za-z][A-Za-z0-9+.-]*://[^\s<>\"'()\[\]{}]+)"
    r"|(?P<email>[A-Za-z0-9.!#$%&'*+/=?^_`{|}~-]+@[A-Za-z0-9_.-]+)"
    r"|(?P<bare>(?<![A-Za-z0-9_.@-])[A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]*)+"
    r"(?![A-Za-z0-9_.@-]))"
)


@lru_cache(maxsize=1)
def _reference_tlds() -> frozenset[str]:
    text = (
        resources.files("creeperman")
        .joinpath(_REFERENCE_RESOURCE)
        .read_text(encoding="utf-8")
    )
    return frozenset(
        line.strip().lower()
        for line in text.splitlines()
        if line.strip() and not line.lstrip().startswith("#")
    )


def _extra_tlds(documented_tlds: Iterable[str] | None) -> frozenset[str]:
    if documented_tlds is None:
        return frozenset()
    result: set[str] = set()
    for value in documented_tlds:
        if not isinstance(value, str):
            raise TypeError("documented_tlds must contain strings")
        normalized = value.strip().lower().lstrip(".")
        if normalized:
            result.add(normalized)
    return frozenset(result)


def _scan_part(part: Part) -> Iterator[Mention]:
    """Discover each occurrence in one regex traversal of one part."""
    for match in _AUTO_RE.finditer(part.text):
        form = match.lastgroup
        assert form is not None
        start, end = match.span()
        while end > start and part.text[end - 1] in _SENTENCE_PUNCTUATION:
            end -= 1
        if end <= start:
            continue
        raw = part.text[start:end]
        mention_id = "auto:" + stable_id(part.id, start, end, raw)[:24]
        yield Mention(
            id=mention_id,
            part=part.id,
            start=start,
            end=end,
            raw=raw,
            form=form,
            website=None,
            website_at=None,
            evidence_type="automatic_text_discovery",
            context_ids=(),
            tld_basis=None,
        )


def _location_error(part: Part, mention: Mention, digest_error: bool) -> str | None:
    if digest_error:
        return "part_digest_mismatch"
    start, end = mention.start, mention.end
    if start is None and end is None:
        return None
    if start is None or end is None:
        return "incomplete_location_offsets"
    if start < 0 or end < start or end > len(part.text):
        return "location_out_of_bounds"
    if part.text[start:end] != mention.raw:
        return "raw_location_mismatch"
    return None


def _extract_host(raw: str, form: str) -> tuple[str | None, str | None, str]:
    normalized_form = form.lower()
    if normalized_form in _URL_FORMS:
        try:
            parsed = urlsplit(raw)
            host = parsed.hostname
        except ValueError:
            return None, "invalid_url", "url_host"
        if not host:
            return None, "url_host_missing", "url_host"
        return host, None, "url_host"
    if normalized_form in _EMAIL_FORMS:
        if raw.count("@") != 1 or any(character.isspace() for character in raw):
            return None, "invalid_email", "email_domain"
        local, host = raw.split("@")
        if not local or not host:
            return None, "invalid_email", "email_domain"
        return host, None, "email_domain"
    if normalized_form in _BARE_FORMS:
        return raw, None, "bare"
    return None, "unsupported_mention_form", "unknown"


def _is_ip(host: str) -> bool:
    try:
        ipaddress.ip_address(host)
    except ValueError:
        return False
    return True


def _valid_syntax(host: str) -> bool:
    if not host or len(host) > 253:
        return False
    labels = host.split(".")
    if len(labels) < 2:
        return False
    for label in labels:
        if not label or len(label) > 63:
            return False
        if label.startswith("-") or label.endswith("-"):
            return False
        if any(
            not ("a" <= character <= "z" or "0" <= character <= "9" or character == "-")
            for character in label
        ):
            return False
    tld = labels[-1]
    return len(tld) >= 2 and all("a" <= character <= "z" for character in tld)


def _has_repeated_complete_tail(host: str) -> bool:
    labels = host.split(".")
    # A one-label repetition (for example example.com.com) can be a real name.
    # Requiring a multi-label block isolates parser concatenation without using
    # public-suffix grouping or guessing a registrable domain.
    for size in range(2, len(labels) // 2 + 1):
        if labels[-size:] == labels[-2 * size : -size]:
            return True
    return False


def _host_error(
    host: str,
    mention: Mention,
    reference_tlds: frozenset[str],
    extra_tlds: frozenset[str],
) -> str | None:
    if _is_ip(host):
        return "ip_address"
    if not _valid_syntax(host):
        return "invalid_host_syntax"
    labels = host.split(".")
    if len(labels) == 2 and labels[0] == "www":
        return "isolated_www_single_label"
    if _has_repeated_complete_tail(host):
        return "repeated_complete_tail"
    tld = labels[-1]
    if (
        tld not in reference_tlds
        and tld not in extra_tlds
        and not (mention.tld_basis and mention.tld_basis.strip())
    ):
        return "unknown_tld"
    return None


def _json_key(value: Mapping[str, Any]) -> str:
    try:
        return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    except (TypeError, ValueError):
        return repr(sorted(value.items()))


def _evidence(
    material: Material,
    mention: Mention,
    verdict_id: str,
    host: str | None,
    years: tuple[int, ...],
    location: Mapping[str, Any],
    effective_website: bool | None,
    context_years: tuple[int, ...],
) -> dict[str, Any]:
    source = material.source
    contexts = [
        {
            "id": context.id,
            "at": dict(context.at),
            "years": list(context.years),
            "meaning": context.meaning,
            "basis_ref": context.basis_ref,
        }
        for context_id in mention.context_ids
        for context in (material.context(context_id),)
    ]
    recovered_url = source.metadata.get("recovered_url") or source.metadata.get("recovery_url")
    return {
        "verdict_id": verdict_id,
        "raw": mention.raw,
        "host": host,
        "years": list(years),
        "source_id": source.id,
        "source_version": source.version,
        "source_sha256": source.sha256,
        "source_file": source.origin_url or source.id,
        "source": {
            "id": source.id,
            "sha256": source.sha256,
            "version": source.version,
            "kind": source.kind,
            "channel": source.channel,
            "origin_url": source.origin_url,
            "custodian": source.custodian,
            "license": source.license,
        },
        "source_summary": f"{source.kind}:{source.id}@{source.version}",
        "origin_url": source.origin_url,
        "recovered_url": recovered_url,
        "original_or_recovered_url": source.origin_url or recovered_url,
        "evidence_type": mention.evidence_type,
        "extraction_method": source.extraction_method,
        "location": dict(location),
        "contexts": contexts,
        "tld_basis": mention.tld_basis,
        "known_facts": {
            "declared_website": mention.website,
            "website": effective_website,
            "website_at": dict(mention.website_at) if mention.website_at is not None else None,
            "context_years": list(context_years),
        },
    }


def _read_mention(
    material: Material,
    part: Part,
    mention: Mention,
    reference_tlds: frozenset[str],
    extra_tlds: frozenset[str],
    digest_error: bool,
) -> Verdict:
    verdict_id = stable_id("creeperman.reader.v1", material.source.id, material.source.version, mention.id)
    location = {
        "part": part.id,
        "locator": dict(part.locator),
        "start": mention.start,
        "end": mention.end,
        "website_at": dict(mention.website_at) if mention.website_at is not None else None,
    }
    is_email = mention.form.lower() in _EMAIL_FORMS
    effective_website = False if is_email else mention.website
    context_years = tuple(
        sorted(
            {
                year
                for context_id in mention.context_ids
                for year in material.context(context_id).years
            }
        )
    )
    annual = effective_website is True and bool(context_years)
    years = context_years if annual else ()
    scope = _CANDIDATE_SCOPES[material.source.channel]

    location_reason = _location_error(part, mention, digest_error)
    if location_reason is not None:
        evidence = _evidence(
            material, mention, verdict_id, None, years, location, effective_website, context_years
        )
        return Verdict(
            id=verdict_id,
            kind="exclusion",
            source=material.source,
            mention_id=mention.id,
            raw=mention.raw,
            host=None,
            location=location,
            years=years,
            scope=scope,
            reason=location_reason,
            normalization={"form": mention.form, "host": None},
            evidence=evidence,
        )

    extracted_host, extraction_reason, extraction = _extract_host(mention.raw, mention.form)
    host = extracted_host.lower() if extracted_host is not None else None
    tld = host.rsplit(".", 1)[-1] if host and "." in host else None
    normalization = {
        "form": mention.form,
        "extraction": extraction,
        "extracted_host": extracted_host,
        "host": host,
        "case": "lowercase",
        "tld": tld,
        "tld_reference": _REFERENCE_RESOURCE,
        "tld_in_reference": tld in reference_tlds if tld else False,
        "tld_documented": tld in extra_tlds if tld else False,
        "tld_basis": mention.tld_basis,
        "email_website_override": is_email and mention.website is not False,
    }
    host_reason = (
        extraction_reason
        if extraction_reason is not None
        else _host_error(host, mention, reference_tlds, extra_tlds)
        if host is not None
        else "host_missing"
    )
    evidence = _evidence(
        material, mention, verdict_id, host, years, location, effective_website, context_years
    )
    if host_reason is not None:
        return Verdict(
            id=verdict_id,
            kind="exclusion",
            source=material.source,
            mention_id=mention.id,
            raw=mention.raw,
            host=host,
            location=location,
            years=years,
            scope=scope,
            reason=host_reason,
            normalization=normalization,
            evidence=evidence,
        )

    missing: list[str] = []
    if effective_website is not True:
        missing.append("website")
    if not context_years:
        missing.append("year")
    return Verdict(
        id=verdict_id,
        kind="annual" if annual else "candidate",
        source=material.source,
        mention_id=mention.id,
        raw=mention.raw,
        host=host,
        location=location,
        years=years,
        scope=scope,
        missing=tuple(missing),
        normalization=normalization,
        evidence=evidence,
    )


def read(material: Material, documented_tlds: Iterable[str] | None = None) -> Iterator[Verdict]:
    """Read each hostname occurrence independently, without network access."""
    reference_tlds = _reference_tlds()
    extra_tlds = _extra_tlds(documented_tlds)
    parts = {part.id: part for part in material.parts}
    digest_errors = {
        part.id: bool(
            part.sha256
            and hashlib.sha256(part.text.encode("utf-8")).hexdigest() != part.sha256.lower()
        )
        for part in material.parts
    }

    located: list[tuple[Part, Mention]] = []
    if material.mentions:
        located.extend((parts[mention.part], mention) for mention in material.mentions)
    else:
        for part in material.parts:
            located.extend((part, mention) for mention in _scan_part(part))

    located.sort(
        key=lambda item: (
            _json_key(item[0].locator),
            item[0].id,
            -1 if item[1].start is None else item[1].start,
            item[1].id,
        )
    )
    return iter(
        [
            _read_mention(
                material,
                part,
                mention,
                reference_tlds,
                extra_tlds,
                digest_errors[part.id],
            )
            for part, mention in located
        ]
    )


__all__ = ["read"]
