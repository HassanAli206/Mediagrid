"""Worker-only API. Every media operation is guarded by its active lease."""
import os
import secrets
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import UUID, uuid4

from fastapi import Depends, FastAPI, File, Header, HTTPException, UploadFile
from fastapi.encoders import jsonable_encoder
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field
from starlette.background import BackgroundTask

from . import scheduler, storage
from .jobs import database, execute
from .worker import probe, run


def worker_auth(authorization: str = Header("")):
    token = os.environ.get("MEDIAGRID_WORKER_TOKEN", "")
    if not token or not secrets.compare_digest(authorization.encode(), ("Bearer " + token).encode()):
        raise HTTPException(401, "Invalid worker credential")


app = FastAPI(dependencies=[Depends(worker_auth)])


class Heartbeat(BaseModel):
    worker: str = Field(min_length=1, max_length=128, pattern=r"^[a-zA-Z0-9_.-]+$")
    cores: float = Field(gt=0, le=4096)
    cpu: float = Field(ge=0, le=1)
    memory_total: int = Field(gt=0)
    memory_free: int = Field(ge=0)
    attempt_id: UUID | None = None


class WorkerRequest(BaseModel):
    worker: str = Field(min_length=1, max_length=128, pattern=r"^[a-zA-Z0-9_.-]+$")


@app.post("/heartbeat")
def heartbeat(body: Heartbeat):
    if body.memory_free > body.memory_total:
        raise HTTPException(422, "Available memory exceeds total memory")
    with database() as db:
        if body.attempt_id:
            execute(db, """UPDATE assignments SET lease_until=clock_timestamp()+make_interval(secs=>?)
                WHERE attempt_id=? AND worker=? AND outcome='RUNNING' AND lease_until>clock_timestamp()""",
                scheduler.LEASE_SECONDS, body.attempt_id, body.worker)
        execute(db, """INSERT INTO workers(id,cores,cpu,memory_total,memory_free,heartbeat)
            VALUES(?,?,?,?,?,clock_timestamp()) ON CONFLICT(id) DO UPDATE SET cores=excluded.cores,
            cpu=excluded.cpu,memory_total=excluded.memory_total,memory_free=excluded.memory_free,
            heartbeat=excluded.heartbeat""", body.worker, body.cores, body.cpu, body.memory_total, body.memory_free)
        if not body.attempt_id:
            execute(db, """UPDATE workers w SET activity=NULL,active_attempt=NULL
                WHERE w.id=? AND w.active_attempt IS NOT NULL AND NOT EXISTS
                (SELECT 1 FROM assignments a WHERE a.attempt_id=w.active_attempt
                 AND a.outcome='RUNNING' AND a.lease_until>clock_timestamp())""", body.worker)
    return {"ok": True}


@app.post("/claim")
def claim(body: WorkerRequest):
    with database() as db:
        items = db.execute("""SELECT s.job_id,s.idx FROM segments s JOIN jobs j ON j.id=s.job_id
            LEFT JOIN assignments a ON a.job_id=s.job_id AND a.idx=s.idx AND a.attempt=s.attempts
            WHERE j.status='PROCESSING' AND (s.status='QUEUED' OR (s.status='RUNNING'
            AND (a.lease_until IS NULL OR a.lease_until<=clock_timestamp())))
            ORDER BY j.created_at,s.idx""").fetchall()
    # scheduler.claim owns its transaction and uses an autocommit connection.
    import psycopg
    from psycopg.rows import dict_row
    with psycopg.connect(autocommit=True, row_factory=dict_row) as db:
        for item in items:
            task = scheduler.claim(db, item["job_id"], item["idx"], body.worker)
            if task:
                return jsonable_encoder({key: task[key] for key in ("job_id", "idx", "attempts", "attempt_id", "preset")})
    return None


def find_active(db, attempt_id, worker):
    row = execute(db, """SELECT s.job_id,s.idx,s.input_key,a.attempt FROM assignments a
        JOIN segments s ON s.job_id=a.job_id AND s.idx=a.idx
        JOIN jobs j ON j.id=s.job_id WHERE a.attempt_id=? AND a.worker=? AND a.outcome='RUNNING'
        AND a.lease_until>clock_timestamp() AND s.status='RUNNING' AND s.attempts=a.attempt
        AND s.worker=a.worker AND j.status='PROCESSING'""", attempt_id, worker).fetchone()
    return row


def active(attempt_id, worker, report_late=False):
    with database() as db:
        row = find_active(db, attempt_id, worker)
        if not row and report_late:
            execute(db, """UPDATE assignments SET rejected_at=COALESCE(rejected_at,clock_timestamp())
                WHERE attempt_id=? AND worker=? AND outcome IN ('RUNNING','EXPIRED')""", attempt_id, worker)
    if not row:
        raise HTTPException(409, "Attempt is no longer active")
    return row


@app.get("/attempts/{attempt_id}/input")
def input_media(attempt_id: UUID, worker: str):
    row = active(attempt_id, worker)
    obj = storage.client().get_object(Bucket=storage.BUCKET, Key=row["input_key"])
    body = obj["Body"]
    return StreamingResponse(body.iter_chunks(1024 * 1024), media_type="video/mp4",
                             headers={"Content-Length": str(obj["ContentLength"])},
                             background=BackgroundTask(body.close))


@app.post("/attempts/{attempt_id}/complete")
def complete(attempt_id: UUID, worker: str, file: UploadFile = File(...)):
    task = active(attempt_id, worker, report_late=True)
    size = file.file.seek(0, os.SEEK_END)
    if not size or size > 512 * 1024 * 1024:
        raise HTTPException(413, "Invalid output size")
    file.file.seek(0)
    try:
        with TemporaryDirectory() as tmp:
            output = Path(tmp) / "output.mp4"
            source = Path(tmp) / "input.mp4"
            with output.open("wb") as target:
                while chunk := file.file.read(1024 * 1024):
                    target.write(chunk)
            storage.client().download_file(storage.BUCKET, task["input_key"], str(source))
            _, source_audio, source_duration = probe(source)
            video, audio, duration = probe(output)
            if (video["codec_name"] != "h264" or video.get("pix_fmt") != "yuv420p"
                    or (source_audio and (not audio or audio["codec_name"] != "aac"))
                    or abs(duration-source_duration) > max(.5, source_duration*.001)):
                raise ValueError("Invalid output streams or duration")
            run("ffmpeg", "-nostdin", "-xerror", "-i", str(output), "-f", "null", "-", timeout=7200)
    except (ValueError, OSError, subprocess.SubprocessError):
        raise HTTPException(422, "Output failed media validation")
    file.file.seek(0)
    key = storage.key(task["job_id"], f"attempts/{attempt_id}/{uuid4()}.mp4")
    storage.client().upload_fileobj(file.file, storage.BUCKET, key)
    task.update(attempts=task["attempt"], attempt_id=attempt_id)
    import psycopg
    from psycopg.rows import dict_row
    with psycopg.connect(autocommit=True, row_factory=dict_row) as db:
        accepted = scheduler.finish(db, task, key, worker)
    if not accepted:
        storage.client().delete_object(Bucket=storage.BUCKET, Key=key)
        raise HTTPException(409, "Attempt is no longer active")
    return {"accepted": True}


@app.post("/attempts/{attempt_id}/fail")
def fail(attempt_id: UUID, body: WorkerRequest):
    task = active(attempt_id, body.worker, report_late=True)
    task.update(attempts=task["attempt"], attempt_id=attempt_id)
    import psycopg
    from psycopg.rows import dict_row
    with psycopg.connect(autocommit=True, row_factory=dict_row) as db:
        if not scheduler.finish(db, task, None, body.worker):
            raise HTTPException(409, "Attempt is no longer active")
    return {"accepted": True}
