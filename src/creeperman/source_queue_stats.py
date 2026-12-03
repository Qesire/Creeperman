"""Incremental queue gauges, updated in existing business transactions.

One schema migration seeds historic state once. Routine status reads use these
few format/state/reason rows plus indexes for oldest/active work, never the full
source or request history. Gauges describe backlog, not production throughput.
"""

COLUMNS = ("tasks", "parsed_input_bytes", "result_bytes", "observation_records", "source_link_records", "known_input_bytes", "unknown_size_tasks")


def values(prefix):
    known = f"coalesce(json_extract({prefix}.task,'$.expected_bytes'),json_extract({prefix}.task,'$.input.bytes'))"
    return ["1", *[f"CASE WHEN {prefix}.state='parsed' THEN coalesce(json_extract({prefix}.manifest,'$.{name}'),0) ELSE 0 END"
                   for name in ("input.bytes", "result.bytes", "stats.observations", "stats.source_links")],
            f"coalesce({known},0)", f"CASE WHEN {known} IS NULL THEN 1 ELSE 0 END"]


def delta(prefix, sign):
    return ("INSERT INTO source_queue_totals VALUES(" + prefix + ".state,json_extract(" + prefix + ".task,'$.format'),"
            + ",".join(f"({sign})*({value})" for value in values(prefix)) + ") ON CONFLICT(state,format) DO UPDATE SET "
            + ",".join(f"{col}=source_queue_totals.{col}+excluded.{col}" for col in COLUMNS) + ";")


def blocker_delta(prefix, sign):
    return (f"INSERT INTO source_blocker_totals VALUES('',{sign}) ON CONFLICT(reason) DO UPDATE SET tasks=tasks+excluded.tasks;"
            f"INSERT INTO source_blocker_totals SELECT 'reason:'||value,{sign} FROM json_each({prefix}.body,'$.reasons') WHERE 1 "
            "ON CONFLICT(reason) DO UPDATE SET tasks=tasks+excluded.tasks;")


REVIEW_COLUMNS = ("reviewed_records", "source_reviewable_keys", "reviewable_sources", "evidence_bearing_sources")


def review_content_delta(prefix, sign):
    return (f"INSERT INTO source_review_content_totals VALUES({prefix}.state,"
            + ",".join(f"({sign})*coalesce(json_extract({prefix}.manifest,'$.stats.{key}'),0)" for key in REVIEW_COLUMNS)
            + ") ON CONFLICT(state) DO UPDATE SET "
            + ",".join(f"{key}={key}+excluded.{key}" for key in REVIEW_COLUMNS) + ";")


DDL = """
CREATE TABLE IF NOT EXISTS source_queue_totals(
 state TEXT NOT NULL,format TEXT NOT NULL,tasks INTEGER NOT NULL,parsed_input_bytes INTEGER NOT NULL,
 result_bytes INTEGER NOT NULL,observation_records INTEGER NOT NULL,source_link_records INTEGER NOT NULL,
 known_input_bytes INTEGER NOT NULL,unknown_size_tasks INTEGER NOT NULL,PRIMARY KEY(state,format));
CREATE TABLE IF NOT EXISTS source_blocker_totals(reason TEXT PRIMARY KEY,tasks INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS source_review_totals(state TEXT PRIMARY KEY,tasks INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS source_review_content_totals(
 state TEXT PRIMARY KEY,reviewed_records INTEGER NOT NULL,source_reviewable_keys INTEGER NOT NULL,
 reviewable_sources INTEGER NOT NULL,evidence_bearing_sources INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS source_review_version_totals(
 singleton INTEGER PRIMARY KEY CHECK(singleton=1),versions INTEGER NOT NULL,payload_bytes INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS source_delivery_totals(
 result_delivery TEXT PRIMARY KEY,tasks INTEGER NOT NULL,logical_result_bytes INTEGER NOT NULL,
 parser_payload_bytes INTEGER NOT NULL,review_payload_bytes INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS source_jobs_oldest ON source_jobs(state,created);
CREATE INDEX IF NOT EXISTS source_leases_active ON source_leases(status,until_epoch,worker);
CREATE INDEX IF NOT EXISTS source_leases_completed ON source_leases(status,ended DESC);
""" + "\n".join(
    f"CREATE TRIGGER IF NOT EXISTS source_queue_{event.lower()} AFTER {event + ' OF state,task,manifest' if event == 'UPDATE' else event} ON source_jobs BEGIN "
    + (delta("OLD", -1) if event in ("UPDATE", "DELETE") else "")
    + (delta("NEW", 1) if event in ("UPDATE", "INSERT") else "") + " END;"
    for event in ("INSERT", "UPDATE", "DELETE")) + "\n" + "\n".join(
    f"CREATE TRIGGER IF NOT EXISTS source_blocker_{event.lower()} AFTER {event} ON source_blockers BEGIN "
    + (blocker_delta("OLD", -1) if event in ("UPDATE", "DELETE") else "")
    + (blocker_delta("NEW", 1) if event in ("UPDATE", "INSERT") else "") + " END;"
    for event in ("INSERT", "UPDATE", "DELETE")) + "\n" + "\n".join(
    f"CREATE TRIGGER IF NOT EXISTS source_review_{event.lower()} AFTER {event + ' OF state' if event == 'UPDATE' else event} ON source_reviews BEGIN "
    + ("INSERT INTO source_review_totals VALUES(OLD.state,-1) ON CONFLICT(state) DO UPDATE SET tasks=tasks-1;" if event in ("UPDATE", "DELETE") else "")
    + ("INSERT INTO source_review_totals VALUES(NEW.state,1) ON CONFLICT(state) DO UPDATE SET tasks=tasks+1;" if event in ("UPDATE", "INSERT") else "") + " END;"
    for event in ("INSERT", "UPDATE", "DELETE"))


def seed(db):
    db.execute("DELETE FROM source_queue_totals")
    db.execute("INSERT INTO source_queue_totals SELECT j.state,json_extract(j.task,'$.format'),"
               + ",".join("sum(" + value + ")" for value in values("j"))
               + " FROM source_jobs j GROUP BY j.state,json_extract(j.task,'$.format')")
    db.execute("DELETE FROM source_blocker_totals")
    db.execute("INSERT INTO source_blocker_totals SELECT '',count(*) FROM source_blockers")
    db.execute("INSERT INTO source_blocker_totals SELECT 'reason:'||r.value,count(*) FROM source_blockers b,"
               "json_each(b.body,'$.reasons') r GROUP BY r.value")
    db.execute("DELETE FROM source_review_totals")
    db.execute("INSERT INTO source_review_totals SELECT state,count(*) FROM source_reviews GROUP BY state")


def delivery_seed(db):
    """Existing commits used full delivery; preserve their factual byte totals."""
    db.execute("""INSERT OR IGNORE INTO source_deliveries
        SELECT j.id,'full',NULL,json_extract(j.manifest,'$.result.bytes'),json_extract(j.manifest,'$.result.bytes'),
        coalesce(json_extract(r.manifest,'$.result.bytes'),0) FROM source_jobs j LEFT JOIN source_reviews r ON r.job=j.id
        WHERE j.state='parsed'""")
    db.execute("DELETE FROM source_delivery_totals")
    db.execute("""INSERT INTO source_delivery_totals
        SELECT result_delivery,count(*),sum(logical_result_bytes),sum(parser_payload_bytes),sum(review_payload_bytes)
        FROM source_deliveries GROUP BY result_delivery""")


DELIVERY_DDL = "\n".join(
    f"CREATE TRIGGER IF NOT EXISTS source_delivery_{event.lower()} AFTER {event} ON source_deliveries BEGIN "
    + ("INSERT INTO source_delivery_totals VALUES(OLD.result_delivery,-1,-OLD.logical_result_bytes,-OLD.parser_payload_bytes,-OLD.review_payload_bytes) "
       "ON CONFLICT(result_delivery) DO UPDATE SET tasks=tasks-1,logical_result_bytes=logical_result_bytes+excluded.logical_result_bytes,"
       "parser_payload_bytes=parser_payload_bytes+excluded.parser_payload_bytes,review_payload_bytes=review_payload_bytes+excluded.review_payload_bytes;"
       if event in ("UPDATE", "DELETE") else "")
    + ("INSERT INTO source_delivery_totals VALUES(NEW.result_delivery,1,NEW.logical_result_bytes,NEW.parser_payload_bytes,NEW.review_payload_bytes) "
       "ON CONFLICT(result_delivery) DO UPDATE SET tasks=tasks+1,logical_result_bytes=logical_result_bytes+excluded.logical_result_bytes,"
       "parser_payload_bytes=parser_payload_bytes+excluded.parser_payload_bytes,review_payload_bytes=review_payload_bytes+excluded.review_payload_bytes;"
       if event in ("UPDATE", "INSERT") else "") + " END;"
    for event in ("INSERT", "UPDATE", "DELETE"))


def migrate(db):
    seed(db)
    delivery_seed(db)


def review_content_seed(db):
    db.execute("DELETE FROM source_review_content_totals")
    db.execute("INSERT INTO source_review_content_totals SELECT state,"
               + ",".join(f"sum(coalesce(json_extract(manifest,'$.stats.{key}'),0))" for key in REVIEW_COLUMNS)
               + " FROM source_reviews GROUP BY state")
    db.execute("INSERT OR REPLACE INTO source_review_version_totals SELECT 1,count(*),"
               "coalesce(sum(json_extract(manifest,'$.result.bytes')),0) FROM source_review_versions")


DDL += "\n" + "\n".join(
    f"CREATE TRIGGER IF NOT EXISTS source_review_content_{event.lower()} AFTER {event + ' OF state,manifest' if event == 'UPDATE' else event} ON source_reviews BEGIN "
    + (review_content_delta("OLD", -1) if event in ("UPDATE", "DELETE") else "")
    + (review_content_delta("NEW", 1) if event in ("UPDATE", "INSERT") else "") + " END;"
    for event in ("INSERT", "UPDATE", "DELETE")) + """
CREATE TRIGGER IF NOT EXISTS source_review_version_count AFTER INSERT ON source_review_versions BEGIN
 INSERT INTO source_review_version_totals VALUES(1,1,json_extract(NEW.manifest,'$.result.bytes'))
 ON CONFLICT(singleton) DO UPDATE SET versions=versions+1,payload_bytes=payload_bytes+excluded.payload_bytes;
END;
"""
