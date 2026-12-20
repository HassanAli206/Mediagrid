"""One execution slot per worker. Database time determines eligibility."""
import json
import os
import socket
import time
from pathlib import Path
from threading import Event, Thread
from uuid import uuid4

from .jobs import database, execute

WORKER = socket.gethostname()
MIN_MEMORY = 128 * 1024**2
ONLINE = "heartbeat > clock_timestamp() - interval '20 seconds'"
LEASE_SECONDS = max(6, int(os.environ.get("MEDIAGRID_LEASE_SECONDS", "30")))
# One processing slot per process. A restarted worker cannot renew its predecessor's token.
active_attempt = None
active_stage = None


def fleet(db):
    return db.execute(f"""SELECT id,cores,cpu,memory_total,memory_free,heartbeat,activity,
        {ONLINE} AS online, CASE WHEN {ONLINE} AND activity IS NULL THEN 1 ELSE 0 END AS free_slots
        FROM workers ORDER BY id""").fetchall()


def choose(workers, policy, last):
    # Start after the previous winner for round robin and deterministic score ties.
    ordered = sorted(workers, key=lambda w: (w["id"] <= (last or ""), w["id"]))
    maximum = max(w["cores"] for w in ordered)
    ranked = []
    for w in ordered:
        score = .5 * w["cores"] * (1-w["cpu"]) / maximum + .3 * w["memory_free"]/w["memory_total"] + .2
        ranked.append({"worker": w["id"], "score": score, "cpu": w["cpu"], "cores": w["cores"],
                       "memory_ratio": w["memory_free"]/w["memory_total"], "free_slots": 1})
    winner = max(ranked, key=lambda r: r["score"]) if policy == "resource-aware" else ranked[0]
    return winner, ranked


def counters():
    # Linux cgroup v2 counters include FFmpeg and other processes inside this container.
    cg = Path("/sys/fs/cgroup")
    host = list(map(int, Path("/proc/stat").read_text().splitlines()[0].split()[1:9]))
    mem = {line.split(':')[0]: int(line.split()[1])*1024
           for line in Path("/proc/meminfo").read_text().splitlines()}
    total, free = mem["MemTotal"], mem["MemAvailable"]
    cores = len(os.sched_getaffinity(0))
    usage = 0
    if (cg/"cpu.max").exists():
        quota, period = (cg/"cpu.max").read_text().split()
        if quota != "max":
            cores = min(cores, int(quota)/int(period))
        usage = int(dict(line.split() for line in (cg/"cpu.stat").read_text().splitlines())["usage_usec"])/1e6
    if (cg/"memory.max").exists():
        limit = (cg/"memory.max").read_text().strip()
        if limit != "max":
            total = min(total, int(limit))
            free = min(free, max(0, int(limit)-int((cg/"memory.current").read_text())))
    return time.monotonic(), sum(host), host[3]+host[4], usage, cores, total, min(total,free)


def heartbeat(stop, ready):
    previous = counters()
    while not stop.wait(.5 if not ready.is_set() else 2):
        current = counters()
        elapsed, ticks, idle, usage = (current[i]-previous[i] for i in range(4))
        cores, total, free = current[4:]
        cpu = min(1, max(0, 1-idle/max(1,ticks), usage/(elapsed*cores)))
        previous = current
        try:
            with database() as db:
                token = active_attempt
                stage_token = active_stage
                if token is not None:
                    execute(db, """UPDATE assignments SET lease_until=clock_timestamp()+make_interval(secs=>?)
                        WHERE attempt_id=? AND worker=? AND outcome='RUNNING'
                        AND lease_until>clock_timestamp()""", LEASE_SECONDS, token, WORKER)
                if stage_token is not None:
                    execute(db, """UPDATE jobs SET stage_lease_until=clock_timestamp()+make_interval(secs=>?)
                        WHERE stage_token=? AND stage_worker=? AND status IN ('PREPARING','FINALIZING')
                        AND stage_lease_until>clock_timestamp()""", LEASE_SECONDS, stage_token, WORKER)
                execute(db, """INSERT INTO workers(id,cores,cpu,memory_total,memory_free,heartbeat)
                    VALUES(?,?,?,?,?,now()) ON CONFLICT(id) DO UPDATE SET cores=excluded.cores,
                    cpu=excluded.cpu,memory_total=excluded.memory_total,memory_free=excluded.memory_free,
                    heartbeat=now()""", WORKER, cores, cpu, total, free)
            ready.set()
        except Exception as exc:
            print(f"Heartbeat unavailable: {type(exc).__name__}", flush=True)


def start_reporting(db):
    execute(db, "UPDATE workers SET activity=NULL,active_attempt=NULL WHERE id=?", WORKER)
    stop, ready = Event(), Event()
    Thread(target=heartbeat, args=(stop,ready), daemon=True).start()
    if not ready.wait(15):
        raise RuntimeError("Could not register worker heartbeat")
    return stop


def claim(db, jid, idx, worker_id=WORKER):
    # Serialize selection and lock the segment only for this short transaction.
    with db.transaction():
        db.execute("SELECT pg_advisory_xact_lock(21344, 711)")
        task = execute(db, """SELECT s.*,j.preset,COALESCE(j.scheduler_policy,'round-robin') AS policy
            FROM segments s JOIN jobs j ON j.id=s.job_id WHERE s.job_id=? AND s.idx=?
            AND j.status='PROCESSING' AND s.status IN ('RUNNING','QUEUED') FOR UPDATE OF s""", jid,idx).fetchone()
        if not task:
            return None
        if task["status"] == "RUNNING":
            expired = execute(db, """UPDATE assignments SET outcome='EXPIRED',ended_at=COALESCE(lease_until,clock_timestamp())
                WHERE job_id=? AND idx=? AND attempt=? AND outcome='RUNNING'
                AND (lease_until IS NULL OR lease_until<=clock_timestamp()) RETURNING attempt""",
                jid,idx,task["attempts"]).fetchone()
            if not expired:
                # An older, pre-history job can have no assignment record at all.
                existing = execute(db, "SELECT 1 FROM assignments WHERE job_id=? AND idx=? AND attempt=?",
                                   jid, idx, task["attempts"]).fetchone()
                if existing:
                    return None
            execute(db,"UPDATE segments SET status='QUEUED' WHERE job_id=? AND idx=?",jid,idx)
        if task["attempts"] >= 3:
            execute(db,"UPDATE segments SET status='FAILED',finished_at=now() WHERE job_id=? AND idx=?",jid,idx)
            execute(db,"UPDATE jobs SET status='FAILED',error=? WHERE id=?",f"Segment {idx+1} exhausted its attempts",jid)
            return None
        workers = execute(db, f"""SELECT * FROM workers WHERE {ONLINE} AND activity IS NULL
            AND memory_free>=? ORDER BY id FOR UPDATE""", MIN_MEMORY).fetchall()
        if not workers:
            return None
        cursor = db.execute("SELECT id FROM workers WHERE last_assigned IS NOT NULL ORDER BY last_assigned DESC LIMIT 1").fetchone()
        winner, candidates = choose(workers, task["policy"], cursor["id"] if cursor else None)
        if winner["worker"] != worker_id:
            return None
        reason = (f"Highest resource score {winner['score']:.3f}" if task["policy"]=="resource-aware"
                  else "Next eligible worker in rotation")
        reason += f" among {len(workers)} eligible"
        attempt = task["attempts"]+1
        token = uuid4()
        execute(db,"UPDATE workers SET activity=?,active_attempt=?,last_assigned=clock_timestamp() WHERE id=?",f"Segment {idx+1} · {jid[:8]}",token,worker_id)
        execute(db,"UPDATE segments SET status='RUNNING',attempts=?,worker=?,started_at=now() WHERE job_id=? AND idx=?",attempt,worker_id,jid,idx)
        execute(db,"""INSERT INTO assignments(job_id,idx,attempt,worker,policy,reason,candidates,attempt_id,lease_until)
            VALUES(?,?,?,?,?,?,?::jsonb,?,clock_timestamp()+make_interval(secs=>?))""",
            jid,idx,attempt,worker_id,task["policy"],reason,json.dumps(candidates),token,LEASE_SECONDS)
        task["attempts"] = attempt
        task["attempt_id"] = token
        return task


def finish(db, task, output_key, worker_id=WORKER):
    jid, idx, attempt = task["job_id"], task["idx"], task["attempts"]
    token = task["attempt_id"]
    with db.transaction():
        current = execute(db, """SELECT s.attempts FROM segments s JOIN jobs j ON j.id=s.job_id
            WHERE s.job_id=? AND s.idx=? AND s.status='RUNNING' AND s.worker=? AND j.status='PROCESSING'
            FOR UPDATE OF s""", jid, idx, worker_id).fetchone()
        outcome = "SUCCEEDED" if output_key else "FAILED"
        accepted = current and current["attempts"] == attempt and execute(db, """UPDATE assignments
            SET outcome=?,ended_at=clock_timestamp() WHERE attempt_id=? AND worker=? AND outcome='RUNNING'
            AND lease_until>clock_timestamp() RETURNING attempt_id""", outcome, token, worker_id).fetchone()
        if accepted:
            status = "QUEUED" if not output_key and attempt < 3 else outcome
            execute(db, """UPDATE segments SET status=?,output_key=?,finished_at=CASE WHEN ?='QUEUED'
                THEN NULL ELSE now() END WHERE job_id=? AND idx=?""",status,output_key,status,jid,idx)
            if status == "FAILED":
                execute(db, "UPDATE jobs SET status='FAILED',error=? WHERE id=? AND status='PROCESSING'",
                        f"Segment {idx+1} exhausted its attempts",jid)
        else:
            execute(db, """UPDATE assignments SET rejected_at=COALESCE(rejected_at,clock_timestamp())
                WHERE attempt_id=? AND outcome IN ('RUNNING','EXPIRED')""", token)
        execute(db, "UPDATE workers SET activity=NULL,active_attempt=NULL WHERE id=? AND active_attempt=?", worker_id, token)
        return bool(accepted)
