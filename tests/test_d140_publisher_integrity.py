"""Keep a malformed printed URL out of the task stream and out of yield."""
from types import SimpleNamespace
import pytest
from creeperman.d140 import publisher_integrity as pi, publisher_stream as ps

CTX = SimpleNamespace(tlds={"org"}, historical_tlds={"retired": {"from_year": 1996, "through_year": 1999}},
                      policy_sha256="4"*64)


def intent(*hosts, year=1999):
    return {"spec": {"edition_year": year}, "entries": [{"selector": {"hostname": h}} for h in hosts],
            "policy": CTX.policy_sha256, "batch": "3"*64}


def test_policy_year_is_checked_without_repairing_the_hostname():
    assert pi.classify(CTX, 1999, "abc.retired") is None
    assert pi.classify(CTX, 2000, "abc.retired") == "unrecognized_terminal_tld"
    assert pi.classify(CTX, 1999, "abc.org") is None
    with pytest.raises(ValueError):
        pi.classify(SimpleNamespace(tlds=set()), 1999, "abc.org")


def test_keep_separate_approved_intents_and_reject_only_unrecognized_suffix():
    ok, bad = intent("abc.org"), intent("abc.invalid")
    issued, excluded = pi.partition([ok, bad], CTX)
    assert issued == [ok] and excluded[0]["rows"] == [[1999, "abc.invalid", "unrecognized_terminal_tld"]]
    assert excluded[0]["id"] == pi.fingerprint(bad)
    with pytest.raises(ValueError, match="different publisher"):
        pi.partition([dict(ok, policy="1"*64)], CTX)
    with pytest.raises(ValueError, match="mixed publisher"):
        pi.partition([intent("abc.org", "abc.invalid")], CTX)


def test_projected_entry_never_earns_discovery_credit_for_a_rejected_suffix():
    entries = intent("web.org", "host.invalid", "old.retired")["entries"]
    obs = [dict(x, year=1999, witness={"source_url": "https://example.org/", "input_sha256": "2"*64})
           for x in entries]
    rows = [(1, {"url": "https://example.org/", "sha256": "2"*64},
             {"outside": obs, "keys": [[1999, e["selector"]["hostname"]] for e in obs], "key": "5"*64})]
    result = ps.select(rows, prior=set(), integrity=CTX)
    assert len(result["entries"]) == result["counts"]["pending"] == 2
    assert result["counts"]["excluded_hosts"] == 1
    assert result["credits"]["https://example.org/"]["units"] == 2
    assert result["exclusions"] == [[1999, "host.invalid", "unrecognized_terminal_tld", "5"*64]]
    old = ps.select(rows, prior=set(), integrity=CTX, reserved={(1999, "host.invalid")})
    assert len(old["entries"]) == 3 and old["credits"]["https://example.org/"]["units"] == 2
    with pytest.raises(ValueError, match="contradicts"):
        ps.select(rows, prior=set(), integrity=CTX, settled={(1999, "host.invalid")})
