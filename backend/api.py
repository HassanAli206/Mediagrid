import os
import asyncio
import json
import secrets
from contextlib import asynccontextmanager
from uuid import UUID, uuid4
from pathlib import Path
from fastapi.staticfiles import StaticFiles

from fastapi import Depends, FastAPI, File, Form, HTTPException, UploadFile, Request
from fastapi.encoders import jsonable_encoder
from fastapi.responses import FileResponse, StreamingResponse
from starlette.background import BackgroundTask
from starlette.concurrency import run_in_threadpool
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from . import storage
from .jobs import PRESETS, database, execute, initialize, postgres, root


@asynccontextmanager
async def lifespan(app):
    if not os.environ.get("MEDIAGRID_TOKEN"):
        raise RuntimeError("Set MEDIAGRID_TOKEN before starting the API.")
    initialize()
    storage.initialize()
    yield


def authorize(credentials: HTTPAuthorizationCredentials = Depends(HTTPBearer())):
    token = os.environ["MEDIAGRID_TOKEN"]
    if not secrets.compare_digest(credentials.credentials.encode(), token.encode()):
        raise HTTPException(401, "Invalid access token")


app = FastAPI(title="MediaGrid", lifespan=lifespan, dependencies=[Depends(authorize)])
PREFIX = "/api/v1/jobs"


@app.post(PREFIX, status_code=202)
def submit(file: UploadFile = File(...), preset: str = Form(...), scheduler_policy: str = Form("round-robin")):
    if scheduler_policy not in {"round-robin", "resource-aware"}:
        raise HTTPException(422, "Unknown scheduling policy")
    if scheduler_policy == "resource-aware" and not postgres():
        raise HTTPException(422, "Resource-aware scheduling requires the Docker worker fleet")
    if preset not in PRESETS:
        raise HTTPException(422, "Unknown processing preset")
    job_id = str(uuid4())
    size = file.file.seek(0, os.SEEK_END)
    if size > 512 * 1024 * 1024:
        raise HTTPException(413, "Maximum upload size is 512 MiB")
    if not size:
        raise HTTPException(422, "Empty upload")
    file.file.seek(0)
    storage.save_source(job_id, file.file)
    with database() as db:
        if postgres():
            execute(db, "INSERT INTO jobs(id,preset,status,filename,scheduler_policy) VALUES(?,?,'SUBMITTED',?,?)",
                    job_id, preset, (file.filename or "Untitled video")[:255], scheduler_policy)
        else:
            execute(db, "INSERT INTO jobs(id,preset,status) VALUES(?,?,'SUBMITTED')", job_id, preset)
    return {"job_id": job_id, "status": "SUBMITTED"}


@app.get(PREFIX)
def history():
    with database() as db:
        order = "created_at DESC, id DESC" if postgres() else "rowid DESC"
        return [dict(row) for row in db.execute(f"SELECT * FROM jobs ORDER BY {order}")]


@app.get(PREFIX + "/{job_id}")
def detail(job_id: UUID):
    with database() as db:
        row = execute(db, "SELECT * FROM jobs WHERE id=?", str(job_id)).fetchone()
        if row is None:
            raise HTTPException(404, "Unknown job")
        job = dict(row)
        job["segments"] = []
        job["assignments"] = []
        if postgres():
            job["segments"] = execute(db, """SELECT idx,status,attempts,worker,started_at,finished_at
                FROM segments WHERE job_id=? ORDER BY idx""", str(job_id)).fetchall()
            job["assignments"] = execute(db, """SELECT idx,attempt,worker,policy,reason,candidates,
                started_at,ended_at,outcome,attempt_id,lease_until,rejected_at FROM assignments WHERE job_id=? ORDER BY started_at,idx""",
                str(job_id)).fetchall()
        return job


@app.get("/api/v1/workers")
def workers():
    if not postgres():
        return []
    from .scheduler import fleet
    with database() as db:
        return fleet(db)


@app.get("/api/v1/analytics")
def analytics():
    if not postgres():
        return []
    with database() as db:
        return db.execute("""SELECT COALESCE(scheduler_policy,'round-robin') AS policy,
            count(*) AS jobs, avg(extract(epoch FROM (finished_at - (created_at::timestamp AT TIME ZONE 'UTC')))) AS average_seconds,
            min(extract(epoch FROM (finished_at - (created_at::timestamp AT TIME ZONE 'UTC')))) AS fastest_seconds
            FROM jobs WHERE status='COMPLETED' AND finished_at IS NOT NULL
            GROUP BY COALESCE(scheduler_policy,'round-robin') ORDER BY policy""").fetchall()


@app.get(PREFIX + "/{job_id}/events")
async def job_events(job_id: UUID, request: Request):
    # Resolve authorization and unknown IDs before sending streaming headers.
    await run_in_threadpool(detail, job_id)
    last_id = request.headers.get("last-event-id")
    if last_id and (not last_id.isdecimal() or int(last_id) > 2**63-1):
        raise HTTPException(400, "Invalid event ID")

    def events_after(cursor):
        with database() as db:
            return execute(db, """SELECT event_id,type,payload,created_at FROM job_events
                WHERE job_id=? AND event_id>? ORDER BY event_id LIMIT 100""", str(job_id), cursor).fetchall()

    def latest():
        with database() as db:
            return execute(db, "SELECT COALESCE(max(event_id),0) AS value FROM job_events WHERE job_id=?",
                           str(job_id)).fetchone()["value"]

    async def stream():
        previous = None
        heartbeat = 0
        cursor = int(last_id) if last_id else (await run_in_threadpool(latest) if postgres() else 0)
        while not await request.is_disconnected():
            if postgres():
                events = await run_in_threadpool(events_after, cursor)
                for event in events:
                    cursor = event["event_id"]
                    payload = json.dumps(jsonable_encoder(event), separators=(",", ":"))
                    yield f"id: {cursor}\nevent: transition\ndata: {payload}\n\n"
            snapshot = json.dumps(jsonable_encoder(await run_in_threadpool(detail, job_id)), separators=(",", ":"))
            if snapshot != previous:
                yield f"event: snapshot\ndata: {snapshot}\n\n"
                previous = snapshot
                heartbeat = 0
            elif heartbeat >= 15:
                yield ": keepalive\n\n"
                heartbeat = 0
            heartbeat += 1
            await asyncio.sleep(1)

    return StreamingResponse(stream(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


@app.get(PREFIX + "/{job_id}/download")
def download(job_id: UUID):
    job = detail(job_id)
    if job["status"] != "COMPLETED":
        raise HTTPException(409, "Validated output is unavailable")
    if storage.shared():
        obj = storage.client().get_object(Bucket=storage.BUCKET, Key=job["output_key"])
        body = obj["Body"]
        return StreamingResponse(body.iter_chunks(1024 * 1024), media_type="video/mp4",
                                 headers={"Content-Length": str(obj["ContentLength"]),
                                          "Content-Disposition": f'attachment; filename="mediagrid-{job_id}.mp4"'},
                                 background=BackgroundTask(body.close))
    return FileResponse(root() / str(job_id) / "output.mp4", media_type="video/mp4",
                        filename=f"mediagrid-{job_id}.mp4")


from .agent_api import app as agent_app
app.mount("/api/v1/agent", agent_app)

frontend = Path(__file__).resolve().parents[1] / "frontend" / "dist"
if frontend.is_dir():
    app.mount("/", StaticFiles(directory=frontend, html=True), name="console")
