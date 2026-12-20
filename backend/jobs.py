import os
import sqlite3
from contextlib import contextmanager
from pathlib import Path


def root():
    return Path(os.environ.get("MEDIAGRID_DATA", ".mediagrid")).resolve()


def postgres():
    return os.environ.get("MEDIAGRID_DB") == "postgres"


@contextmanager
def database():
    if postgres():
        import psycopg
        from psycopg.rows import dict_row
        with psycopg.connect(row_factory=dict_row) as connection:
            yield connection
        return
    root().mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(root() / "jobs.sqlite3", timeout=15)
    connection.row_factory = sqlite3.Row
    try:
        with connection:
            yield connection
    finally:
        connection.close()


def initialize():
    with database() as db:
        db.execute("""CREATE TABLE IF NOT EXISTS jobs (
            id TEXT PRIMARY KEY, preset TEXT NOT NULL, status TEXT NOT NULL,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, error TEXT
        )""")
        if postgres():
            db.execute("ALTER TABLE jobs ADD COLUMN IF NOT EXISTS output_key TEXT")
            db.execute("""ALTER TABLE jobs ADD COLUMN IF NOT EXISTS filename TEXT,
                          ADD COLUMN IF NOT EXISTS prep_attempts INTEGER NOT NULL DEFAULT 0,
                          ADD COLUMN IF NOT EXISTS merge_attempts INTEGER NOT NULL DEFAULT 0""")
            db.execute("""CREATE TABLE IF NOT EXISTS segments (
                job_id TEXT REFERENCES jobs(id), idx INTEGER NOT NULL, input_key TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'QUEUED', attempts INTEGER NOT NULL DEFAULT 0,
                worker TEXT, output_key TEXT, started_at TIMESTAMPTZ, finished_at TIMESTAMPTZ,
                PRIMARY KEY(job_id,idx))""")
            db.execute("ALTER TABLE jobs ADD COLUMN IF NOT EXISTS scheduler_policy TEXT")
            db.execute("ALTER TABLE jobs ADD COLUMN IF NOT EXISTS finished_at TIMESTAMPTZ")
            db.execute("""ALTER TABLE jobs ADD COLUMN IF NOT EXISTS stage_token UUID,
                ADD COLUMN IF NOT EXISTS stage_worker TEXT, ADD COLUMN IF NOT EXISTS stage_lease_until TIMESTAMPTZ""")
            db.execute("""CREATE TABLE IF NOT EXISTS workers (
                id TEXT PRIMARY KEY, cores REAL NOT NULL, cpu REAL NOT NULL, memory_total BIGINT NOT NULL,
                memory_free BIGINT NOT NULL, heartbeat TIMESTAMPTZ NOT NULL, activity TEXT,
                last_assigned TIMESTAMPTZ)""")
            db.execute("""CREATE TABLE IF NOT EXISTS assignments (
                job_id TEXT, idx INTEGER, attempt INTEGER, worker TEXT NOT NULL, policy TEXT NOT NULL,
                reason TEXT NOT NULL, candidates JSONB NOT NULL, outcome TEXT NOT NULL DEFAULT 'RUNNING',
                started_at TIMESTAMPTZ NOT NULL DEFAULT now(), ended_at TIMESTAMPTZ,
                PRIMARY KEY(job_id,idx,attempt), FOREIGN KEY(job_id,idx) REFERENCES segments(job_id,idx))""")
            db.execute("""ALTER TABLE assignments ADD COLUMN IF NOT EXISTS attempt_id UUID,
                ADD COLUMN IF NOT EXISTS lease_until TIMESTAMPTZ,
                ADD COLUMN IF NOT EXISTS rejected_at TIMESTAMPTZ""")
            db.execute("CREATE UNIQUE INDEX IF NOT EXISTS assignment_token ON assignments(attempt_id)")
            db.execute("ALTER TABLE workers ADD COLUMN IF NOT EXISTS active_attempt UUID")
            db.execute("""CREATE TABLE IF NOT EXISTS job_events (
                event_id BIGSERIAL PRIMARY KEY, job_id TEXT NOT NULL, type TEXT NOT NULL,
                payload JSONB NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp())""")
            db.execute("CREATE INDEX IF NOT EXISTS job_events_job_id_event_id ON job_events(job_id,event_id)")
            db.execute("""CREATE OR REPLACE FUNCTION mediagrid_record_event() RETURNS trigger AS $$
                DECLARE jid TEXT; event_type TEXT; info JSONB;
                BEGIN
                  IF TG_TABLE_NAME='jobs' THEN
                    IF TG_OP='UPDATE' AND NEW.status IS NOT DISTINCT FROM OLD.status THEN RETURN NEW; END IF;
                    jid := NEW.id;
                    event_type := 'job.stage_changed';
                    info := jsonb_build_object('status', NEW.status);
                  ELSIF TG_TABLE_NAME='segments' THEN
                    IF TG_OP='UPDATE' AND NEW.status IS NOT DISTINCT FROM OLD.status THEN RETURN NEW; END IF;
                    jid := NEW.job_id;
                    event_type := 'segment.status_changed';
                    info := jsonb_build_object('index', NEW.idx, 'status', NEW.status, 'attempt', NEW.attempts);
                  ELSE
                    IF TG_OP='UPDATE' AND NEW.outcome IS NOT DISTINCT FROM OLD.outcome
                       AND NEW.rejected_at IS NOT DISTINCT FROM OLD.rejected_at THEN RETURN NEW; END IF;
                    jid := NEW.job_id;
                    event_type := 'attempt.changed';
                    info := jsonb_build_object('index', NEW.idx, 'attempt', NEW.attempt,
                        'worker', NEW.worker, 'outcome', NEW.outcome, 'rejected_at', NEW.rejected_at);
                  END IF;
                  -- Hold until commit so replay IDs reflect commit order.
                  PERFORM pg_advisory_xact_lock(21344,712);
                  INSERT INTO job_events(job_id,type,payload) VALUES(jid,event_type,info);
                  RETURN NEW;
                END; $$ LANGUAGE plpgsql""")
            for table in ("jobs", "segments", "assignments"):
                db.execute(f"DROP TRIGGER IF EXISTS mediagrid_events ON {table}")
                db.execute(f"""CREATE TRIGGER mediagrid_events AFTER INSERT OR UPDATE ON {table}
                    FOR EACH ROW EXECUTE FUNCTION mediagrid_record_event()""")


def execute(db, statement, *args):
    return db.execute(statement.replace("?", "%s") if postgres() else statement, args)




PRESETS = {"resize-720p": 720, "compress-1080p": 1080, "transcode-mp4": None}
