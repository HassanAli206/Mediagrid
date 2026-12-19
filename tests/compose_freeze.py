"""Run from the project root with two idle local Docker workers."""
import hashlib
import json
import os
import subprocess
import time
from pathlib import Path
from urllib.request import Request, urlopen
from uuid import uuid4

BASE = "http://localhost:8000"


def main():
    env = dict(line.split("=", 1) for line in Path(".env").read_text().splitlines() if "=" in line)
    headers = {"Authorization": "Bearer " + os.getenv("MEDIAGRID_TOKEN", env["MEDIAGRID_TOKEN"])}

    def get(path):
        with urlopen(Request(BASE + path, headers=headers), timeout=15) as response:
            return response.read()

    containers = subprocess.check_output(["docker", "compose", "ps", "-q", "worker"], text=True).split()
    hosts = {subprocess.check_output(["docker", "inspect", "--format", "{{.Config.Hostname}}", c],
                                     text=True).strip(): c for c in containers}
    fleet = json.loads(get("/api/v1/workers"))
    if len(hosts) != 2 or {w["id"] for w in fleet if w["online"]} != set(hosts) or any(
        w["activity"] for w in fleet if w["online"]
    ):
        raise RuntimeError("This test requires exactly two idle local workers")

    boundary = uuid4().hex
    form = (f'--{boundary}\r\nContent-Disposition: form-data; name="preset"\r\n\r\nresize-720p\r\n'
            f'--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="Lease freeze test.mp4"\r\n'
            'Content-Type: video/mp4\r\n\r\n').encode() + get("/sample.mp4") + f'\r\n--{boundary}--\r\n'.encode()
    req = Request(BASE + "/api/v1/jobs", data=form,
                  headers={**headers, "Content-Type": "multipart/form-data; boundary=" + boundary})
    with urlopen(req, timeout=30) as response:
        jid = json.load(response)["job_id"]
    path = "/api/v1/jobs/" + jid
    print("Freeze test job", jid, flush=True)
    paused = None
    initial_deadlines = {}
    renewed = False
    try:
        deadline = time.monotonic() + 240
        while time.monotonic() < deadline:
            job = json.loads(get(path))
            if job["status"] == "FAILED":
                raise RuntimeError(job["error"])
            running = [a for a in job["assignments"] if a["outcome"] == "RUNNING"]
            for a in running:
                initial = initial_deadlines.setdefault(a["attempt_id"], a["lease_until"])
                renewed |= initial != a["lease_until"]
            accepted = {s["idx"]: s["attempts"] for s in job["segments"] if s["status"] == "SUCCEEDED"}
            if paused is None and running and accepted and renewed:
                victim = running[-1]
                container = hosts[victim["worker"]]
                subprocess.run(["docker", "pause", container], check=True, stdout=subprocess.DEVNULL)
                paused = container
                previous = accepted
                print("Paused", victim["worker"], "during segment", victim["idx"] + 1, flush=True)
            if job["status"] == "COMPLETED":
                break
            time.sleep(.15)
        else:
            raise TimeoutError("Job did not complete with its original worker frozen")
        assert paused is not None and renewed
        history = job["assignments"]
        assert any(a["attempt_id"] == victim["attempt_id"] and a["outcome"] == "EXPIRED" for a in history)
        assert any(a["idx"] == victim["idx"] and a["worker"] != victim["worker"] and
                   a["attempt"] == victim["attempt"] + 1 and a["outcome"] == "SUCCEEDED" for a in history)
        assert all(accepted[idx] == count for idx, count in previous.items())
        original = get(path + "/download")
        digest = hashlib.sha256(original).hexdigest()
        subprocess.run(["docker", "compose", "exec", "-T", "api", "ffmpeg", "-v", "error", "-xerror",
                        "-i", "pipe:0", "-f", "null", "-"], input=original, check=True)
    finally:
        if paused:
            subprocess.run(["docker", "unpause", paused], check=True, stdout=subprocess.DEVNULL)
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        job = json.loads(get(path))
        late = next(a for a in job["assignments"] if a["attempt_id"] == victim["attempt_id"])
        if late["rejected_at"]:
            assert late["outcome"] == "EXPIRED" and job["status"] == "COMPLETED"
            assert hashlib.sha256(get(path + "/download")).hexdigest() == digest
            print("Renewal, expiry, replacement and late rejection verified. Output SHA-256", digest)
            return
        time.sleep(.5)
    raise TimeoutError("Resumed worker did not report a rejected late result")


if __name__ == "__main__":
    main()
