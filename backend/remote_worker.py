"""Remote media worker using only authenticated coordinator endpoints."""
import os
import socket
import subprocess
import time
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event, Thread

import httpx

from .scheduler import counters
from .worker import process

WORKER = os.environ.get("MEDIAGRID_WORKER_ID", socket.gethostname())
BASE = os.environ["MEDIAGRID_COORDINATOR_URL"].rstrip("/") + "/api/v1/agent"
TOKEN = os.environ["MEDIAGRID_WORKER_TOKEN"]
active_attempt = None


def client():
    return httpx.Client(base_url=BASE, headers={"Authorization": "Bearer " + TOKEN}, timeout=60)


def report(stop):
    previous = counters()
    with client() as connection:
        while not stop.wait(2):
            current = counters()
            elapsed, ticks, idle, usage = (current[i]-previous[i] for i in range(4))
            cores, total, free = current[4:]
            cpu = min(1, max(0, 1-idle/max(1, ticks), usage/(max(elapsed, .001)*cores)))
            previous = current
            try:
                response = connection.post("/heartbeat", json={"worker": WORKER, "cores": cores, "cpu": cpu,
                    "memory_total": total, "memory_free": free, "attempt_id": active_attempt})
                response.raise_for_status()
            except httpx.HTTPError as exc:
                print(f"Heartbeat failed: {exc}", flush=True)


def main():
    global active_attempt
    stop = Event()
    Thread(target=report, args=(stop,), daemon=True).start()
    try:
        with client() as connection:
            while True:
                try:
                    response = connection.post("/claim", json={"worker": WORKER})
                    response.raise_for_status()
                    task = response.json()
                    if not task:
                        time.sleep(1)
                        continue
                    active_attempt = task["attempt_id"]
                    path = "/attempts/" + active_attempt
                    with TemporaryDirectory() as tmp:
                        folder = Path(tmp)
                        with connection.stream("GET", path + "/input", params={"worker": WORKER}) as response:
                            response.raise_for_status()
                            with (folder / "source.mp4").open("wb") as output:
                                for chunk in response.iter_bytes():
                                    output.write(chunk)
                        process({"id": task["job_id"], "preset": task["preset"]}, folder, None, report_stages=False)
                        with (folder / "output.mp4").open("rb") as output:
                            response = connection.post(path + "/complete", params={"worker": WORKER},
                                                       files={"file": ("output.mp4", output, "video/mp4")}, timeout=7200)
                        response.raise_for_status()
                    print(f"Completed {task['job_id']} segment {task['idx'] + 1}", flush=True)
                except (httpx.HTTPError, OSError, ValueError, subprocess.SubprocessError) as exc:
                    print(f"Worker task failed: {exc}", flush=True)
                    if active_attempt:
                        try:
                            connection.post("/attempts/" + active_attempt + "/fail", json={"worker": WORKER})
                        except httpx.HTTPError:
                            pass
                    time.sleep(2)
                finally:
                    active_attempt = None
    finally:
        stop.set()


if __name__ == "__main__":
    main()
