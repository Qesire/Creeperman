"""A second, paid copy of a printed winners table can corroborate a retained row.

Both captures keep their own input digest. The calendar and second page supply
the date. The retained worker stream supplies the actual site selector.
"""
import hashlib
import json

from .. import source_execution, source_review
from . import historical_review, philweb_directory, site_awards
from .common import fingerprint, require


def printed(rows):
    return [r["record"] for r in rows if r.get("record_type")=="observation"
            and r["record"].get("kind")=="text_url"]


def compare(first, other):
    rows = printed(first)
    require(rows and rows == printed(other), "different printed records")
    return fingerprint(rows)


def join(source, rows, manifest, body, receipt, calendar):
    url = source["source_url"]
    issue = philweb_directory.issue(url)
    require(issue and source["origin_family"]=="philweb" and source["contract"]=="directory-philweb-v1"
            and source["format"]=="html" and source["task_id"]==manifest["task_id"]
            and source["input"]==manifest["binding"]["input"], "unbound award report")
    number, day = issue
    page, proof = calendar
    require(proof["url"] in (philweb_directory.ROOT, philweb_directory.BASE+"page/4/")
            and proof["provider"]==receipt["provider"]==source["provider"] and receipt["url"]==url
            and len({proof["attempt_id"],receipt["attempt_id"],manifest["attempt_id"]})==3
            and len(page)==proof["bytes"] and hashlib.sha256(page).hexdigest()==proof["sha256"]
            and len(body)==receipt["bytes"] and hashlib.sha256(body).hexdigest()==receipt["sha256"],
            "unverified corroboration receipts")
    _, catalog = site_awards.parse("philweb",proof["url"],page)
    matches = [e for e in catalog if e["url"]==url]
    require(len(matches)==1 and matches[0]["published"]==day.isoformat()
            and matches[0]["title"]==philweb_directory.title(number,day),"different award date")
    task = dict(schema=source_execution.SCHEMA, source_url=url, source_id=source["source_id"],
                format="html", origin_family="philweb", contract=source["contract"],
                input=dict(bytes=len(body),sha256=receipt["sha256"]))
    _, data = source_execution.parse_bytes(task,body)
    second = list(map(json.loads,data.splitlines()))
    binding = compare(rows,second)
    values = historical_review.proposals(task,body,second)
    require(values,"no printed award")
    primary = dict(source["input"],url=url,provider=source["provider"],attempt_id=manifest["attempt_id"],
                   kind="verified_worker_input",batch=manifest["batch_id"])
    out = []
    for value in values:
        field = value["witness"]
        key = source_review._entry_selector_key(value["selector"])
        selected = [r for r in printed(rows) if source_review._directory_entry_key(r)==key]
        require(len(selected)==1 and field["input_sha256"]==receipt["sha256"]
                and field["edition"]==day.isoformat() and value["year"]==day.year
                and selected[0]["raw_reference"]==selected[0]["original_url"]==field["original_url"]
                and not selected[0]["year_evidence_for_target"] and selected[0]["observed_year"] is None,
                "unmatched original award record")
        # This new witness identifies the primary observation. The independent
        # citation remains intact and its position is equality-checked above.
        witness = dict(recipe=field["recipe"],source_url=url,input_sha256=primary["sha256"],
                       original_url=field["original_url"],hostname=field["hostname"],
                       entry_location="Worker text_url and verified copy, "+field["entry_location"],
                       edition=field["edition"],listing=field["listing"],
                       date_basis="Paid archive calendar and separate winners report, "+field["date_basis"],
                       date_witness=field,calendar=dict(receipt=proof,link=matches[0]),
                       report_receipt=receipt,printed_records_sha256=binding)
        out.append(dict(value,witness=witness))
    return out,primary
