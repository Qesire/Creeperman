"""Incremental queue gauges, updated in existing business transactions.

One schema migration seeds historic state once. Routine status reads use these
few format/state/reason rows plus indexes for oldest/active work, never the full
source or request history. Gauges describe backlog, not production throughput.
"""

COLUMNS = ("tasks", "parsed_input_bytes", "result_bytes", "observation_records", "source_link_records", "known_input_bytes", "unknown_size_tasks")


def intake_blockers(db):
    totals = dict(db.execute("SELECT reason,tasks FROM source_blocker_totals WHERE tasks>0"))
    return {"blocked_candidates": totals.get("", 0),
            "blocked_by_reason": {key.removeprefix("reason:"): value for key, value in totals.items() if key},
            "snapshot": "incremental_intake"}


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
    readiness_seed(db)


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


# Current review versions only. These categories overlap: a source may have no
# retained core-year keys and also have empty rules. Neither means its original
# contains no dates, nor that a policy change alone will produce contribution.
READINESS_COLUMNS = ("tasks", "with_core_year_keys", "without_core_year_keys", "unknown_core_year_keys",
                     "empty_review_rules", "invalid_review_rules", "missing_authority", "missing_rule_version",
                     "hostname_semantics_unavailable", "known_policy_blocked", "core_year_keys_lack_qualification")
PROFILE_SCHEMA = "source-observation-profile-v1"
PROFILE_FIELDS = ("with_observed_year", "without_observed_year", "core_year_records", "outside_core_year_records",
                  "explicit_reference_only_records", "dated_reference_only_records")
PROFILE_COLUMNS = ("profiled_sources", "unknown_sources", *PROFILE_FIELDS)


def readiness_values(prefix):
    manifest = prefix + ".manifest"
    keys = f"json_extract({manifest},'$.stats.unique_host_years')"
    known = f"json_type({manifest},'$.stats.unique_host_years')='integer' AND {keys}>=0"
    rule_type = f"json_type({manifest},'$.review_policy.rules')"
    empty = f"{rule_type}='array' AND json_array_length({manifest},'$.review_policy.rules')=0"
    invalid = f"coalesce({rule_type},'missing')<>'array'"
    authority = f"coalesce(json_type({manifest},'$.authority'),'missing')<>'object'"
    version = f"coalesce(json_extract({manifest},'$.review_policy.rule_version'),'')=''"
    semantics = (f"EXISTS(SELECT 1 FROM json_each({manifest},'$.diagnostics') d "
                 "WHERE d.value LIKE 'hostname_semantics_unavailable%')")
    qualified = f"json_extract({manifest},'$.stats.source_reviewable_keys')"
    return ["1", *[f"CASE WHEN {condition} THEN 1 ELSE 0 END" for condition in (
        f"({known}) AND {keys}>0", f"({known}) AND {keys}=0", f"NOT coalesce(({known}),0)",
        empty, invalid, authority, version, semantics,
        f"({empty}) OR ({invalid}) OR ({authority}) OR ({version}) OR ({semantics})",
        f"({known}) AND json_type({manifest},'$.stats.source_reviewable_keys')='integer' AND {qualified}>=0 AND {keys}>{qualified}")]]


def readiness_delta(prefix, sign):
    return (f"INSERT INTO source_review_readiness_totals VALUES({prefix}.state,"
            + ",".join(f"({sign})*({value})" for value in readiness_values(prefix))
            + ") ON CONFLICT(state) DO UPDATE SET "
            + ",".join(f"{key}={key}+excluded.{key}" for key in READINESS_COLUMNS) + ";")


def profile_values(prefix):
    manifest = prefix + ".manifest"
    field = lambda key: f"json_extract({manifest},'$.observation_profile.{key}')"
    checks = [f"{field('schema')}='{PROFILE_SCHEMA}'",
              f"json_type({manifest},'$.stats.observations')='integer'"]
    checks += [f"json_type({manifest},'$.observation_profile.{key}')='integer' AND {field(key)}>=0"
               for key in PROFILE_FIELDS]
    checks += [f"{field('with_observed_year')}+{field('without_observed_year')}=json_extract({manifest},'$.stats.observations')",
               f"{field('core_year_records')}+{field('outside_core_year_records')}={field('with_observed_year')}",
               f"{field('dated_reference_only_records')}<={field('explicit_reference_only_records')}",
               f"{field('dated_reference_only_records')}<={field('with_observed_year')}",
               f"{field('explicit_reference_only_records')}<={field('with_observed_year')}+{field('without_observed_year')}"]
    known = " AND ".join("(" + check + ")" for check in checks)
    return [f"CASE WHEN {known} THEN 1 ELSE 0 END", f"CASE WHEN {known} THEN 0 ELSE 1 END",
            *[f"CASE WHEN {known} THEN {field(key)} ELSE 0 END" for key in PROFILE_FIELDS]]


def profile_delta(prefix, sign):
    return ("INSERT INTO source_parser_profile_totals SELECT 1,"
            + ",".join(f"({sign})*({value})" for value in profile_values(prefix))
            + f" WHERE {prefix}.state='parsed' ON CONFLICT(singleton) DO UPDATE SET "
            + ",".join(f"{key}={key}+excluded.{key}" for key in PROFILE_COLUMNS) + ";")


def readiness_seed(db):
    """One migration over small manifests; immutable receipts stay unchanged."""
    db.execute("DELETE FROM source_review_readiness_totals")
    db.execute("INSERT INTO source_review_readiness_totals SELECT r.state,"
               + ",".join("sum(" + value + ")" for value in readiness_values("r"))
               + " FROM source_reviews r GROUP BY r.state")
    db.execute("DELETE FROM source_parser_profile_totals")
    db.execute("INSERT INTO source_parser_profile_totals SELECT 1,"
               + ",".join("coalesce(sum(" + value + "),0)" for value in profile_values("j"))
               + " FROM source_jobs j WHERE j.state='parsed'")


def readiness_summary(db):
    """Read fixed aggregate rows, never parser bodies or the source history."""
    rows = db.execute("SELECT * FROM source_review_readiness_totals WHERE tasks>0").fetchall()
    reviews = {row[0]: dict(zip(READINESS_COLUMNS, tuple(row)[1:])) for row in rows}
    pending = reviews.get("review_pending", {})
    profile = db.execute("SELECT * FROM source_parser_profile_totals WHERE singleton=1").fetchone()
    profiles = dict(zip(PROFILE_COLUMNS, tuple(profile)[1:])) if profile else dict.fromkeys(PROFILE_COLUMNS, 0)
    return {"review_readiness_by_state": reviews,
            "review_waiting_policy_sources": pending.get("known_policy_blocked", 0),
            "review_pending_without_core_year_keys_sources": pending.get("without_core_year_keys", 0),
            "review_readiness_scope": "current retained reviews; categories overlap; known policy blockers are not exhaustive",
            "review_date_scope": "policy-derived keys; zero retained keys does not establish that parser/original dates are absent",
            "parser_observation_profile": {"schema": PROFILE_SCHEMA, **profiles,
                "scope": "current parsed manifests with valid profiles; raw record counts include duplicates and reference-only dates",
                "unknown_scope": "missing or invalid profiles; excluded from record totals, not counted as zero dated records"}}


DDL += """
CREATE TABLE IF NOT EXISTS source_review_readiness_totals(
 state TEXT PRIMARY KEY,
""" + ",".join(key + " INTEGER NOT NULL" for key in READINESS_COLUMNS) + ");\n" + """
CREATE TABLE IF NOT EXISTS source_parser_profile_totals(
 singleton INTEGER PRIMARY KEY CHECK(singleton=1),
""" + ",".join(key + " INTEGER NOT NULL" for key in PROFILE_COLUMNS) + ");\n" + "\n".join(
    f"CREATE TRIGGER IF NOT EXISTS source_review_readiness_{event.lower()} AFTER {event + ' OF state,manifest' if event == 'UPDATE' else event} ON source_reviews BEGIN "
    + (readiness_delta("OLD", -1) if event in ("UPDATE", "DELETE") else "")
    + (readiness_delta("NEW", 1) if event in ("UPDATE", "INSERT") else "") + " END;"
    for event in ("INSERT", "UPDATE", "DELETE")) + "\n" + "\n".join(
    f"CREATE TRIGGER IF NOT EXISTS source_parser_profile_{event.lower()} AFTER {event + ' OF state,manifest' if event == 'UPDATE' else event} ON source_jobs BEGIN "
    + (profile_delta("OLD", -1) if event in ("UPDATE", "DELETE") else "")
    + (profile_delta("NEW", 1) if event in ("UPDATE", "INSERT") else "") + " END;"
    for event in ("INSERT", "UPDATE", "DELETE"))
