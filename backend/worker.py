import json
import math
import os
import shutil
import sqlite3
import subprocess
import time
from contextlib import closing, nullcontext
from uuid import uuid4

from . import storage
from .jobs import PRESETS, database, execute, initialize, postgres, root


def run(program, *args, timeout):
    return subprocess.run([program, "-v", "error", *args], capture_output=True,
                          check=True, timeout=timeout).stdout


def probe(path):
    metadata = json.loads(run("ffprobe", "-protocol_whitelist", "file",
                              "-show_format", "-show_streams",
                              "-of", "json", str(path), timeout=30))
    streams = metadata["streams"]
    video = next((s for s in streams if s["codec_type"] == "video"
                  and not s.get("disposition", {}).get("attached_pic")), None)
    duration = float(metadata["format"].get("duration", 0))
    if not video or not math.isfinite(duration) or duration <= 0:
        raise ValueError("Expected an MP4 containing a timed video stream")
    audio = next((s for s in streams if s["codec_type"] == "audio"), None)
    format_name = metadata["format"].get("format_name", "")
    if "mov" not in format_name.split(",") and "matroska" not in format_name.split(","):
        raise ValueError("Supported containers are MP4, MOV and MKV")
    if "matroska" in format_name.split(",") and (
            video.get("codec_name") != "h264" or (audio and audio.get("codec_name") != "aac")):
        raise ValueError("MKV requires H.264 video and optional AAC audio")
    return video, audio, duration


def stage(job_id, status, error=None, session=None):
    with nullcontext(session) if session is not None else database() as db:
        execute(db, "UPDATE jobs SET status=?,error=? WHERE id=?", status, error, job_id)


def process(job, folder, session, report_stages=True):
    source, temp = folder / "source.mp4", folder / "processing.mp4"
    video, audio, duration = probe(source)
    limit = PRESETS[job["preset"]]
    scale = f"min(ih,{limit})" if limit else "ih"
    if report_stages:
        stage(job["id"], "PROCESSING", session=session)
    run("ffmpeg", "-nostdin", "-y", "-protocol_whitelist", "file",
        "-i", str(source), "-map", f"0:{video['index']}", "-map", "0:a:0?",
        "-vf", f"scale=-2:'max(2,trunc(({scale})/2)*2)'",
        "-c:v", "libx264", "-crf", "25" if job["preset"] == "compress-1080p" else "23",
        "-threads", "2", "-pix_fmt", "yuv420p", "-c:a", "aac",
        "-movflags", "+faststart", str(temp), timeout=7200)
    if report_stages:
        stage(job["id"], "FINALIZING", session=session)
    out, sound, length = probe(temp)
    if (out["codec_name"] != "h264" or out["pix_fmt"] != "yuv420p"
            or (limit and out["height"] > limit)
            or (audio and (not sound or sound["codec_name"] != "aac"))
            or abs(duration - length) > max(0.5, duration * 0.001)):
        raise ValueError("Output failed codec, dimensions, audio or duration checks")
    run("ffmpeg", "-nostdin", "-xerror", "-i", str(temp), "-f", "null", "-", timeout=7200)
    os.replace(temp, folder / "output.mp4")


def finish_job(job, session=None):
    output_key = storage.key(job["id"], f"results/{uuid4()}.mp4")
    try:
        with storage.workspace(job["id"], output_key) as folder:
            process(job, folder, session)
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        message = str(exc) if isinstance(exc, ValueError) else "Media processing failed. Check the input MP4 and worker installation."
        stage(job["id"], "FAILED", message, session)
    else:
        if session is None:
            stage(job["id"], "COMPLETED")
        else:
            execute(session, "UPDATE jobs SET status='COMPLETED',output_key=? WHERE id=?",
                    output_key, job["id"])


def process_next():
    with database() as db:
        db.execute("BEGIN IMMEDIATE")
        job = db.execute("SELECT * FROM jobs WHERE status='SUBMITTED' ORDER BY rowid LIMIT 1").fetchone()
        if not job:
            return False
        db.execute("UPDATE jobs SET status='PREPARING' WHERE id=?", (job["id"],))
    finish_job(job)
    return True


def main():
    if not all(shutil.which(tool) for tool in ("ffmpeg", "ffprobe")):
        raise SystemExit("Add FFmpeg and FFprobe to PATH before starting the worker.")
    if postgres():
        from .scheduler import start_reporting
        from .pipeline import process_postgres
        import psycopg
        from psycopg.rows import dict_row
        with psycopg.connect(autocommit=True, row_factory=dict_row) as session:
            stop = start_reporting(session)
            try:
                while True:
                    if not process_postgres(session):
                        time.sleep(.5)
            finally:
                stop.set()
    initialize()
    # A separate database holds a process-lifetime lock without blocking the API.
    with closing(sqlite3.connect(root() / "worker.lock.sqlite3", timeout=0)) as lock:
        try:
            lock.execute("BEGIN EXCLUSIVE")
        except sqlite3.OperationalError:
            raise SystemExit("A worker already owns this data directory.")
        with database() as db:
            db.execute("""UPDATE jobs SET status='SUBMITTED'
                          WHERE status IN ('PREPARING','PROCESSING','FINALIZING')""")
        while True:
            if not process_next():
                time.sleep(1)


if __name__ == "__main__":
    main()
