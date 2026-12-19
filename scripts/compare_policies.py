"""Compare both policies on the bundled video with one CPU burner inside worker 1."""
import json
import os
import subprocess
import time
from pathlib import Path
from urllib.request import Request, urlopen
from uuid import uuid4

BASE = "http://127.0.0.1:8000"


def trial(token, media, policy):
    boundary = uuid4().hex
    fields = {"preset": "resize-720p", "scheduler_policy": policy}
    parts = [f'--{boundary}\r\nContent-Disposition: form-data; name="{k}"\r\n\r\n{v}\r\n'.encode()
             for k, v in fields.items()]
    parts.extend([f'--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="Benchmark {policy}.mp4"\r\nContent-Type: video/mp4\r\n\r\n'.encode(),
                  media, f'\r\n--{boundary}--\r\n'.encode()])
    headers = {"Authorization": "Bearer " + token}
    start = time.monotonic()
    req = Request(BASE+"/api/v1/jobs", data=b"".join(parts),
                  headers={**headers, "Content-Type": "multipart/form-data; boundary="+boundary})
    with urlopen(req, timeout=30) as response:
        jid = json.load(response)["job_id"]
    while time.monotonic()-start < 210:
        with urlopen(Request(BASE+"/api/v1/jobs/"+jid, headers=headers), timeout=10) as response:
            job = json.load(response)
        if job["status"] == "FAILED":
            raise RuntimeError(job["error"])
        if job["status"] == "COMPLETED":
            elapsed = time.monotonic()-start
            assert all(s["status"]=="SUCCEEDED" for s in job["segments"])
            assert len(job["assignments"]) >= len(job["segments"]) > 0
            print(f"{policy}: {elapsed:.2f}s, job {jid}", flush=True)
            for a in job["assignments"]:
                print(f"  segment {a['idx']+1}, {a['worker']}, {a['outcome']}: {a['reason']}", flush=True)
            return
        time.sleep(.25)
    raise TimeoutError(jid)


def main():
    env = dict(line.split("=",1) for line in Path(".env").read_text().splitlines() if "=" in line)
    token = os.environ.get("MEDIAGRID_TOKEN", env["MEDIAGRID_TOKEN"])
    with urlopen(BASE+"/sample.mp4",timeout=30) as response:
        media = response.read()
    prefix = ["docker","compose","exec","--index","1","-T","worker"]
    marker = "/tmp/mediagrid-benchmark-"+uuid4().hex
    program = """import sys,time,socket
from pathlib import Path
p=Path(sys.argv[1])
p.touch()
end=time.monotonic()+450
while p.exists() and time.monotonic()<end:
    sum(i*i for i in range(100000))
p.unlink(missing_ok=True)
"""
    print("Loaded worker:",subprocess.check_output(prefix+["hostname"],text=True).strip(),flush=True)
    load = subprocess.Popen(prefix+["python","-c",program,marker])
    try:
        time.sleep(5)
        for policy in ("round-robin","resource-aware"):
            if load.poll() is not None:
                raise RuntimeError("CPU load exited early")
            trial(token, media, policy)
            time.sleep(5)
    finally:
        subprocess.run(prefix+["python","-c","import pathlib,sys; pathlib.Path(sys.argv[1]).unlink(missing_ok=True)",marker],check=True)
        load.wait(timeout=10)


if __name__ == "__main__":
    main()
