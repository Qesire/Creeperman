from __future__ import annotations

import hashlib
import json
import re
from decimal import Decimal
from functools import lru_cache
from importlib import resources

HOST_RE = re.compile(
    r"(?=.{1,253}\Z)"
    r"(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+"
    r"[a-z]{2,63}\Z"
)
MODEL_NAME = "CC-MAIN-2024-10/q2_tld_top_langs.json"
_ZERO = Decimal("0")


def normalize_host(host: str) -> str:
    """Return the ledger's comparison form without inferring another hostname."""
    if not isinstance(host, str):
        raise ValueError("host must be a string")
    normalized = host.strip().lower()
    return normalized[:-1] if normalized.endswith(".") else normalized


def valid_host(host: str) -> bool:
    return HOST_RE.fullmatch(normalize_host(host)) is not None


def rightmost_tld(host: str) -> str:
    normalized = normalize_host(host)
    return normalized.rsplit(".", 1)[-1] if normalized else ""


def _model_bytes() -> bytes:
    return (
        resources.files("creeperman")
        .joinpath("data/q2_tld_top_langs.json")
        .read_bytes()
    )


@lru_cache(maxsize=1)
def model_digest() -> str:
    return hashlib.sha256(_model_bytes()).hexdigest()


@lru_cache(maxsize=1)
def load_english_weights() -> dict[str, Decimal]:
    raw = json.loads(_model_bytes().decode("utf-8"))
    required = ("tld", "lang", "perc_of_tld")
    if any(key not in raw for key in required):
        raise ValueError("model JSON must contain tld, lang, and perc_of_tld")
    weights: dict[str, Decimal] = {}
    for tld, language, percentage in zip(
        raw["tld"], raw["lang"], raw["perc_of_tld"], strict=True
    ):
        if tld and language == "eng":
            weights[str(tld).lower()] = Decimal(str(percentage)) / Decimal("100")
    if not weights:
        raise ValueError("model contains no English TLD weights")
    return weights


def weight_for_host(host: str) -> Decimal:
    """Look up only the right-most TLD; an unmatched host has zero weight."""
    return load_english_weights().get(rightmost_tld(host), _ZERO)


def english_weight(host: str) -> Decimal:
    return weight_for_host(host)


def calculate_eed(hosts) -> Decimal:
    """Calculate a fresh estimate; stored first-publication EED is never repriced."""
    normalized = {normalize_host(host) for host in hosts if normalize_host(host)}
    return sum((weight_for_host(host) for host in normalized), _ZERO)


def clear_model_cache() -> None:
    """Test hook for an isolated package-resource model, not a ledger operation."""
    load_english_weights.cache_clear()
    model_digest.cache_clear()
