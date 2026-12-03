"""Small request-history gauges and atomic completed-request telemetry."""
from . import pipeline_metrics
from .sqlite_runtime import initialize_schema

DDL = """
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
    initialize_schema(db, "source-network-metrics-v1", DDL, migrate=seed)
    pipeline_metrics.initialize(db, now=now)


def record(db, row, *, token, status, bytes, error, now):
    family, node, context = "unclassified", row["worker"], {"permit_id": row["id"]}
    if row["kind"] == "robots":
        stage, family, node = "robots", "robots", pipeline_metrics.NODE
    else:
        stage = "download"
        if db.execute("SELECT 1 FROM sqlite_schema WHERE name='source_leases'").fetchone():
            item = db.execute("""SELECT l.job,json_extract(j.task,'$.origin_family'),json_extract(j.task,'$.source_id')
                FROM source_leases l JOIN source_jobs j ON j.id=l.job WHERE l.token=?""", (token,)).fetchone()
            if item:
                context.update(job=item[0], source_id=item[2])
                family = item[1]
    pipeline_metrics.record_batch(db, "source-http:" + row["id"], stage=stage,
        node=pipeline_metrics.dimension(node), family=pipeline_metrics.dimension(family), counters={
            "requests": 1, "http_successes": int(error is None and status is not None and 200 <= status < 300),
            "http_failures": int(error is not None or status is not None and status >= 400),
            "received_bytes": bytes, "throttled_requests": int(status == 429)}, context=context, now=now)
