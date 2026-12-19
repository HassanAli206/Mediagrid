"""PostgreSQL coordinates preparation, independent segment claims and publication."""
import os
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from botocore.exceptions import BotoCoreError, ClientError

from . import scheduler, storage
from .jobs import execute
from .worker import probe, process, run


def download(key, path):
    storage.client().download_file(storage.BUCKET, key, str(path))


def upload(job_id, name, path):
    key = storage.key(job_id, f"{uuid4()}/{name}")
    storage.client().upload_file(str(path), storage.BUCKET, key)
    return key


def prepare(db, job, folder):
    source = folder / "source.mp4"
    download(storage.key(job["id"], "source.mp4"), source)
    video, _, _ = probe(source)
    target = max(1, int(os.getenv("MEDIAGRID_SEGMENT_SECONDS", "30")))
    run("ffmpeg", "-nostdin", "-protocol_whitelist", "file", "-i", str(source),
        "-map", f"0:{video['index']}", "-c:v", "copy", "-f", "segment", "-segment_time",
        str(target), "-reset_timestamps", "1", str(folder / "part-%08d.mp4"), timeout=1800)
    parts = sorted(folder.glob("part-*.mp4"))
    if not parts:
        raise ValueError("Partitioning produced no video segments")
    keys = [upload(job["id"], part.name, part) for part in parts]
    with db.transaction():
        accepted = execute(db, """UPDATE jobs SET status='PROCESSING',stage_token=NULL,
            stage_worker=NULL,stage_lease_until=NULL WHERE id=? AND status='PREPARING' AND stage_token=?
            AND stage_lease_until>clock_timestamp() RETURNING id""", job["id"], job["stage_token"]).fetchone()
        if not accepted:
            return
        for index, key in enumerate(keys):
            execute(db, "INSERT INTO segments(job_id,idx,input_key) VALUES(?,?,?)", job["id"], index, key)


def merge(db, job, folder):
    rows = execute(db, "SELECT idx,output_key FROM segments WHERE job_id=? ORDER BY idx", job["id"])
    names = []
    for row in rows:
        name = f"part-{row['idx']}.mp4"
        download(row["output_key"], folder / name)
        names.append(f"file '{name}'")
    manifest = folder / "parts.txt"
    manifest.write_text("\n".join(names), encoding="ascii")
    source = folder / "source.mp4"
    download(storage.key(job["id"], "source.mp4"), source)
    original, audio, duration = probe(source)
    result = folder / "result.mp4"
    # Encode the original audio once, avoiding AAC priming at every segment boundary.
    run("ffmpeg", "-nostdin", "-protocol_whitelist", "file", "-f", "concat", "-safe", "1",
        "-i", str(manifest), "-protocol_whitelist", "file", "-i", str(source),
        "-map", "0:v:0", "-map", "1:a:0?", "-c:v", "copy", "-c:a", "aac",
        "-movflags", "+faststart", str(result), timeout=7200)
    video, sound, length = probe(result)
    if (abs(duration-length) > max(.5, duration*.001) or video["codec_name"] != "h264"
            or (audio and (not sound or sound["codec_name"] != "aac"))
            or abs(float(original.get("duration", duration)) - float(video.get("duration", length))) > max(.5, duration*.001)
            or (audio and sound and abs(
                (float(original.get("start_time", 0)) - float(audio.get("start_time", 0))) -
                (float(video.get("start_time", 0)) - float(sound.get("start_time", 0)))
            ) > .25)
            or (original.get("nb_frames") and original["nb_frames"] != video.get("nb_frames"))):
        raise ValueError("Merged stream, frame count or duration differs from the source")
    run("ffmpeg", "-nostdin", "-xerror", "-i", str(result), "-f", "null", "-", timeout=7200)
    key = upload(job["id"], "result.mp4", result)
    accepted = execute(db, """UPDATE jobs SET status='COMPLETED',output_key=?,error=NULL,
        finished_at=clock_timestamp(),stage_token=NULL,stage_worker=NULL,stage_lease_until=NULL
        WHERE id=? AND status='FINALIZING' AND stage_token=? AND stage_lease_until>clock_timestamp()
        RETURNING id""", key, job["id"], job["stage_token"]).fetchone()
    if not accepted:
        storage.client().delete_object(Bucket=storage.BUCKET, Key=key)


def work_segment(db):
    candidates = db.execute("""SELECT s.job_id,s.idx FROM segments s JOIN jobs j ON j.id=s.job_id
        LEFT JOIN assignments a ON a.job_id=s.job_id AND a.idx=s.idx AND a.attempt=s.attempts
        WHERE j.status='PROCESSING' AND (s.status='QUEUED' OR (s.status='RUNNING'
        AND (a.lease_until IS NULL OR a.lease_until<=clock_timestamp())))
        ORDER BY j.created_at,s.idx""")
    for item in candidates:
        jid, idx = item["job_id"], item["idx"]
        task = scheduler.claim(db, jid, idx)
        if not task:
            continue
        scheduler.active_attempt = task["attempt_id"]
        key = None
        try:
            with TemporaryDirectory() as tmp:
                folder = Path(tmp)
                download(task["input_key"], folder / "source.mp4")
                process({"id": jid, "preset": task["preset"]}, folder, db, report_stages=False)
                key = upload(jid, f"segment-{idx}-{task['attempt_id']}.mp4", folder / "output.mp4")
        except (ValueError, OSError, subprocess.SubprocessError, BotoCoreError, ClientError) as exc:
            print(f"Segment {jid}/{idx} attempt {task['attempts']}: {exc}", flush=True)
        finally:
            scheduler.active_attempt = None
        accepted = scheduler.finish(db, task, key)
        if key and not accepted:
            storage.client().delete_object(Bucket=storage.BUCKET, Key=key)
        return True
    return False


def work_stage(db):
    eligible = """j.status IN ('SUBMITTED','PREPARING','PROCESSING','FINALIZING') AND NOT EXISTS
        (SELECT 1 FROM segments s WHERE s.job_id=j.id AND s.status <> 'SUCCEEDED')
        AND (j.stage_token IS NULL OR j.stage_lease_until<=clock_timestamp())"""
    candidates = db.execute(f"SELECT id FROM jobs j WHERE {eligible} ORDER BY created_at,id")
    for item in candidates:
        jid = item["id"]
        token = uuid4()
        with db.transaction():
            job = execute(db, f"""SELECT j.*,EXISTS(SELECT 1 FROM segments WHERE job_id=j.id) AS ready
                FROM jobs j WHERE j.id=? AND {eligible} FOR UPDATE OF j""", jid).fetchone()
            if not job:
                continue
            status, counter, operation = (("FINALIZING", "merge_attempts", merge) if job["ready"]
                                          else ("PREPARING", "prep_attempts", prepare))
            if job[counter] >= 3:
                execute(db, "UPDATE jobs SET status='FAILED',error=? WHERE id=?",
                        f"{status.title()} exceeded its attempt limit", jid)
                continue
            execute(db, f"""UPDATE jobs SET status=?,{counter}={counter}+1,stage_token=?,stage_worker=?,
                stage_lease_until=clock_timestamp()+make_interval(secs=>?) WHERE id=?""",
                status, token, scheduler.WORKER, scheduler.LEASE_SECONDS, jid)
            execute(db, "UPDATE workers SET activity=? WHERE id=?", status.title(), scheduler.WORKER)
        job["stage_token"] = token
        scheduler.active_stage = token
        try:
            with TemporaryDirectory() as tmp:
                operation(db, job, Path(tmp))
        except (ValueError, OSError, subprocess.SubprocessError, BotoCoreError, ClientError) as exc:
            print(f"{jid} {status}: {exc}", flush=True)
            terminal = isinstance(exc, (ValueError, subprocess.CalledProcessError)) or job[counter] >= 2
            if terminal:
                message = str(exc) if isinstance(exc, ValueError) else f"{status.title()} failed. Check that the input is supported."
                execute(db, """UPDATE jobs SET status='FAILED',error=?,stage_token=NULL,stage_worker=NULL,
                    stage_lease_until=NULL WHERE id=? AND stage_token=? AND stage_lease_until>clock_timestamp()""",
                    message, jid, token)
            else:
                execute(db, """UPDATE jobs SET stage_token=NULL,stage_worker=NULL,stage_lease_until=NULL
                    WHERE id=? AND stage_token=? AND stage_lease_until>clock_timestamp()""", jid, token)
        finally:
            scheduler.active_stage = None
            execute(db, "UPDATE workers SET activity=NULL WHERE id=?", scheduler.WORKER)
        return True
    return False


def process_postgres(db):
    return work_segment(db) or work_stage(db)
