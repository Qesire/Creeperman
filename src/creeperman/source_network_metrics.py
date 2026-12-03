"""Small request-history gauges and atomic completed-request telemetry."""
from . import pipeline_metrics
from .sqlite_runtime import initialize_schema

DDL = """
CREATE TABLE IF NOT EXISTS source_network_costs(
 permit_id TEXT PRIMARY KEY,active_seconds REAL,elapsed_seconds REAL NOT NULL);
CREATE TABLE IF NOT EXISTS source_network_feedback_receipts(
 seq INTEGER PRIMARY KEY AUTOINCREMENT,permit_id TEXT NOT NULL UNIQUE,job TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS source_network_permit_lease_end ON source_network_permits(token_hash,ended);
CREATE TABLE IF NOT EXISTS source_network_totals(
 singleton INTEGER PRIMARY KEY CHECK(singleton=1),permitted_requests INTEGER NOT NULL,
 completed_requests INTEGER NOT NULL,last_permit_created_epoch REAL,last_request_permit_epoch REAL,
 last_http_completed_epoch REAL,received_http_body_bytes INTEGER NOT NULL,throttled_requests INTEGER NOT NULL,
 robots_completed_requests INTEGER NOT NULL,source_completed_requests INTEGER NOT NULL);
CREATE TRIGGER IF NOT EXISTS source_network_permit_count AFTER INSERT ON source_network_permits BEGIN
 UPDATE source_network_totals SET permitted_requests=permitted_requests+1,
 last_permit_created_epoch=max(coalesce(last_permit_created_epoch,NEW.started),NEW.started) WHERE singleton=1;
END;
CREATE TRIGGER IF NOT EXISTS source_network_receipt_count AFTER UPDATE OF ended ON source_network_permits
 WHEN OLD.ended IS NULL AND NEW.ended IS NOT NULL BEGIN
 UPDATE source_network_totals SET completed_requests=completed_requests+1,
 last_http_completed_epoch=max(coalesce(last_http_completed_epoch,NEW.ended),NEW.ended),
 received_http_body_bytes=received_http_body_bytes+coalesce(NEW.bytes,0),
 throttled_requests=throttled_requests+CASE WHEN NEW.http_status=429 THEN 1 ELSE 0 END,
 robots_completed_requests=robots_completed_requests+CASE WHEN NEW.kind='robots' THEN 1 ELSE 0 END,
 source_completed_requests=source_completed_requests+CASE WHEN NEW.kind='source' THEN 1 ELSE 0 END
 WHERE singleton=1;
END;
CREATE TRIGGER IF NOT EXISTS source_network_grant_time AFTER INSERT ON source_network_grants BEGIN
 UPDATE source_network_totals SET last_request_permit_epoch=max(coalesce(last_request_permit_epoch,NEW.granted),NEW.granted) WHERE singleton=1;
END;
"""


def initialize(db, *, now):
    def seed(connection):
        connection.execute("""INSERT OR REPLACE INTO source_network_totals
            SELECT 1,count(*),count(ended),max(started),
            (SELECT max(granted) FROM source_network_grants),max(ended),coalesce(sum(bytes),0),
            coalesce(sum(http_status=429),0),coalesce(sum(kind='robots' AND ended IS NOT NULL),0),
            coalesce(sum(kind='source' AND ended IS NOT NULL),0) FROM source_network_permits""")
    initialize_schema(db, "source-network-metrics-v1", DDL, version="3", migrate=seed)
    pipeline_metrics.initialize(db, now=now)
    with db:
        pipeline_metrics.start_counter_observation(db, ["not_modified_responses"], now=now)


def record(db, row, *, token, status, bytes, error, now, active_seconds=None):
    # Ended-started includes admission/client gaps, so it is elapsed time only.
    # Keep unmeasured active time NULL rather than inventing a throughput.
    db.execute("INSERT OR IGNORE INTO source_network_costs VALUES(?,?,?)",
               (row["id"], active_seconds, max(0, now - row["started"])))
    family, node, context = "unclassified", row["worker"], {"permit_id": row["id"]}
    item = None
    if db.execute("SELECT 1 FROM sqlite_schema WHERE name='source_leases'").fetchone():
        item = db.execute("""SELECT l.job,json_extract(j.task,'$.origin_family'),json_extract(j.task,'$.source_id')
            FROM source_leases l JOIN source_jobs j ON j.id=l.job WHERE l.token=?""", (token,)).fetchone()
        if item:
            context.update(job=item[0], source_id=item[2])
            # Insert at completion, not admission: slow earlier permits may
            # finish after later ones. This cursor cannot skip late receipts.
            db.execute("INSERT OR IGNORE INTO source_network_feedback_receipts(permit_id,job) VALUES(?,?)",
                       (row["id"], item[0]))
    if row["kind"] == "robots":
        stage, family, node = "robots", "robots", pipeline_metrics.NODE
    else:
        stage = "download"
        if item:
            family = item[1]
    counters = {
            "requests": 1, "http_successes": int(error is None and status is not None and (200 <= status < 300 or stage == "robots" and status == 304)),
            "http_failures": int(error is not None or status is not None and status >= 400),
            "received_bytes": bytes, "throttled_requests": int(status == 429)}
    if stage == "robots":
        counters["not_modified_responses"] = int(error is None and status == 304)
    pipeline_metrics.record_batch(db, "source-http:" + row["id"], stage=stage,
        node=pipeline_metrics.dimension(node), family=pipeline_metrics.dimension(family), counters=counters, context=context, now=now,
        active_seconds=active_seconds)


def robot_admission(db, *, now):
    """Read current operations and per-origin policy state, never HTTP history."""
    if not db.execute("SELECT 1 FROM sqlite_schema WHERE name='source_network_robot_checks'").fetchone():
        return None
    has_leases = db.execute("SELECT 1 FROM sqlite_schema WHERE name='source_leases'").fetchone()
    if has_leases:
        active = """((p.lease_rowid IS NULL AND p.seen>?) OR EXISTS(
            SELECT 1 FROM source_leases l WHERE l.rowid=p.lease_rowid AND l.status='leased' AND l.until_epoch>?))"""
        args = [now - 120, now]
    else:
        active, args = "p.seen>?", [now - 120]
    rows = db.execute(f"""SELECT p.origin,count(*) AS pending_requests,
        sum(CASE WHEN p.decision IS NULL OR p.valid_until<=? THEN 1 ELSE 0 END) AS waiting_for_validation,
        sum(CASE WHEN p.decision IS NOT NULL AND p.valid_until>? AND json_extract(p.decision,'$.allowed')=1 THEN 1 ELSE 0 END) AS validated_waiting_for_source,
        min(p.created) AS oldest_requested_epoch
        FROM source_network_robot_checks p WHERE p.permit_id IS NULL AND {active} GROUP BY p.origin""",
        [now, now, *args]).fetchall()
    policies = db.execute("""SELECT count(*) AS origins,
        coalesce(sum(code IS NOT NULL AND expires<=checked),0) AS zero_freshness_origins,
        coalesce(sum(fetching IS NOT NULL AND fetch_until>?),0) AS validations_in_progress
        FROM source_network_robots""", (now,)).fetchone()
    return {**dict(policies), "by_origin": [dict(row) for row in rows],
            "pending_requests": sum(row["pending_requests"] for row in rows),
            "validated_waiting_for_source": sum(row["validated_waiting_for_source"] for row in rows),
            "semantics": "in_progress_source_operation_decisions_not_extended_http_cache_freshness"}
