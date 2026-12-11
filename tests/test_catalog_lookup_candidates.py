"""Catalog lookup candidates retain the archive's actual status and MIME."""
import pytest

from creeperman.catalog import ingest, review_export
from creeperman.cdx import FIELDS, QUERY_SCOPE
from creeperman.core import RULE, VERSION, bit, canonical, jsonl
from creeperman.jobs import JOB_SCHEMA, RESULT_SCHEMA, job_id
from creeperman.online_plans import publish
from creeperman.store import Store


def retained_lookup(store, operation, status, mime, *, change=None):
    target = {"hostname": "host.example.org", "target_mask": bit(1999),
              "original_url": "http://host.example.org/news"}
    witness = dict(zip(FIELDS, ["19990102030405", target["original_url"], status, mime, "-", "123"]))
    if change:
        change(witness)
    response_ref = store.put_bytes(canonical([FIELDS, [witness[key] for key in FIELDS]]))
    if operation == "online":
        envelope = publish(store, "ia", "lookup", [target], "test-authority", "retained-index")
        record = {"action": "lookup", "provider": "ia", "request_input": target}
    else:
        job = {"schema": JOB_SCHEMA, "operation": "verify", "version": VERSION, "policy": RULE,
               "provider": "ia-cdx", "authority": "test-authority", "max_requests": 1,
               "input": store.put_bytes(canonical(target)), "query_scope": QUERY_SCOPE}
        envelope = {"job_id": job_id(job), "job_ref": store.put_json(job), "operation": operation}
        record = {"provider": "ia-cdx", "hostname": target["hostname"], "target_mask": target["target_mask"]}
    record.update(record_line=1, state="potential_witness", requests=1, query_scope=QUERY_SCOPE,
                  potential_witnesses=[witness], response_ref=response_ref)
    manifest = {"schema": RESULT_SCHEMA, "policy": RULE, "operation": operation,
                "authority": "test-authority", "job_id": envelope["job_id"], "job_ref": envelope["job_ref"],
                "result": store.put_json(record), "qualified_new_eed": None, "query_scope": QUERY_SCOPE}
    return store.put_json(manifest), witness, response_ref


@pytest.mark.parametrize("operation", ["online", "verify"])
@pytest.mark.parametrize("status,mime", [("301", "text/html"), (403, "text/html"), ("200", "text/plain")])
def test_non_200_and_non_html_records_reach_pending_review_with_original_fields(
        tmp_path, operation, status, mime):
    store = Store(str(tmp_path / "store"))
    manifest, witness, response_ref = retained_lookup(store, operation, status, mime)
    catalog = tmp_path / "catalog.sqlite"
    report = ingest(store, catalog, [manifest, manifest])
    assert report["potential_witness_records"] == 1
    assert report["qualified_new_eed"] is None
    out = tmp_path / "review.jsonl"
    review_export(catalog, out, "test-authority", include="all", store=store)
    row, = [row for _, row in jsonl(out)]
    assert row["index_record"] == witness
    assert row["capture_status"] == status and type(row["capture_status"]) is type(status)
    assert row["capture_mimetype"] == mime
    assert row["source_ref"] == response_ref
    assert row["hostname"] == "host.example.org" and row["year"] == 1999
    assert row["validation_status"] == "pending_review"
    assert row["query_scope_complete"] is False
    assert "evidence_type" not in row


@pytest.mark.parametrize("operation", ["online", "verify"])
@pytest.mark.parametrize("field,value", [
    ("original", "http://other.example.org/news"),
    ("timestamp", "20000102030405"),
    ("statuscode", True),
    ("mimetype", ["text/html"]),
])
def test_lookup_candidate_relaxation_preserves_host_year_and_field_types(
        tmp_path, operation, field, value):
    store = Store(str(tmp_path / "store"))
    manifest, _, _ = retained_lookup(store, operation, "403", "text/plain",
        change=lambda witness: witness.update({field: value}))
    with pytest.raises(ValueError, match="(invalid online lookup witness|witness not supported by target)"):
        ingest(store, tmp_path / "catalog.sqlite", [manifest])


@pytest.mark.parametrize("operation", ["online", "verify"])
def test_lookup_witness_still_requires_a_retained_response_binding(tmp_path, operation):
    store = Store(str(tmp_path / "store"))
    manifest_ref, _, _ = retained_lookup(store, operation, "301", "text/plain")
    manifest = store.get_json(manifest_ref)
    record = store.get_json(manifest["result"])
    del record["response_ref"]
    manifest["result"] = store.put_json(record)
    with pytest.raises(ValueError, match="(invalid online lookup witness|witness not supported by target)"):
        ingest(store, tmp_path / "catalog.sqlite", [store.put_json(manifest)])
