"""Run repeatable benchmarks against one remote and one local worker."""
import argparse
import hashlib
import json
import os
import statistics
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.request import Request, urlopen
from uuid import uuid4

BASE = "http://localhost:8000"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--video", type=Path, help="MP4 to use instead of the bundled sample")
    parser.add_argument("--loaded-only", action="store_true", help="Run only the loaded policy comparison")
    parser.add_argument("--preset", choices=("resize-720p", "compress-1080p", "transcode-mp4"), default="resize-720p")
    args = parser.parse_args()
    if args.repetitions < 1:
        parser.error("repetitions must be positive")
    env = dict(line.split("=", 1) for line in Path(".env").read_text().splitlines() if "=" in line)
    token = os.environ.get("MEDIAGRID_TOKEN") or env["MEDIAGRID_TOKEN"]
    headers = {"Authorization": "Bearer " + token}

    def request(path, data=None, extra=None):
        with urlopen(Request(BASE + path, data=data, headers={**headers, **(extra or {})}), timeout=30) as response:
            return response.read()

    def fleet():
        return [worker for worker in json.loads(request("/api/v1/workers")) if worker["online"]]

    def wait_workers(count):
        for _ in range(90):
            workers = fleet()
            if len(workers) == count and all(not worker["activity"] for worker in workers):
                return workers
            time.sleep(1)
        raise RuntimeError(f"Expected {count} idle online workers")

    workers = wait_workers(2)
    local = subprocess.check_output(["docker", "compose", "exec", "-T", "worker", "hostname"], text=True).strip()
    if local not in {worker["id"] for worker in workers}:
        raise RuntimeError("The local worker does not match the online fleet")
    if any(j["status"] not in ("COMPLETED", "FAILED") for j in json.loads(request("/api/v1/jobs"))):
        raise RuntimeError("Wait for active jobs to complete before benchmarking")
    video = args.video.read_bytes() if args.video else request("/sample.mp4")
    report = {"started_at": datetime.now(timezone.utc).isoformat(), "video_sha256": hashlib.sha256(video).hexdigest(),
              "video_bytes": len(video), "preset": args.preset, "workers": workers, "runs": []}
    output = Path(".mediagrid") / ("benchmark-" + datetime.now().strftime("%Y%m%d-%H%M%S") + ".json")
    output.parent.mkdir(exist_ok=True)

    def save():
        output.write_text(json.dumps(report, indent=2), encoding="utf-8")

    def trial(scenario, policy):
        boundary = uuid4().hex
        fields = {"preset": args.preset, "scheduler_policy": policy}
        parts = [f'--{boundary}\r\nContent-Disposition: form-data; name="{k}"\r\n\r\n{v}\r\n'.encode()
                 for k, v in fields.items()]
        parts.extend([f'--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="Benchmark {scenario}.mp4"\r\nContent-Type: video/mp4\r\n\r\n'.encode(),
                      video, f'\r\n--{boundary}--\r\n'.encode()])
        start = time.monotonic()
        job_id = json.loads(request("/api/v1/jobs", b"".join(parts),
                                   {"Content-Type": "multipart/form-data; boundary=" + boundary}))["job_id"]
        record = {"scenario": scenario, "policy": policy, "job_id": job_id, "status": "RUNNING"}
        report["runs"].append(record)
        save()
        deadline = time.monotonic() + 900
        while time.monotonic() < deadline:
            job = json.loads(request("/api/v1/jobs/" + job_id))
            if job["status"] in ("COMPLETED", "FAILED"):
                break
            time.sleep(.5)
        else:
            raise TimeoutError(job_id)
        record.update(status=job["status"], elapsed_seconds=round(time.monotonic()-start, 3),
                      segments=job["segments"], assignments=job["assignments"], error=job["error"])
        save()
        if job["status"] != "COMPLETED":
            raise RuntimeError(f"Job {job_id} failed: {job['error']}")
        print(scenario, job_id, record["elapsed_seconds"], "seconds", flush=True)

    stopped = False
    load = None
    marker = "/tmp/mediagrid-load-" + uuid4().hex
    docker = ["docker", "compose", "exec", "-T", "worker"]
    try:
        if not args.loaded_only:
            subprocess.run(["docker", "compose", "stop", "worker"], check=True)
            stopped = True
            wait_workers(1)
            for _ in range(args.repetitions):
                trial("one-worker", "round-robin")
            subprocess.run(["docker", "compose", "start", "worker"], check=True)
            stopped = False
            wait_workers(2)
            for _ in range(args.repetitions):
                trial("two-workers", "round-robin")
        program = ("import pathlib,sys,time; p=pathlib.Path(sys.argv[1]); p.touch(); "
                   "end=time.monotonic()+7200; "
                   "exec('while p.exists() and time.monotonic()<end:\\n sum(i*i for i in range(100000))')")
        load = subprocess.Popen(docker + ["python", "-c", program, marker])
        time.sleep(5)
        for _ in range(args.repetitions):
            for policy in ("round-robin", "resource-aware"):
                if load.poll() is not None:
                    raise RuntimeError("CPU load exited unexpectedly")
                trial("loaded-" + policy, policy)
                time.sleep(3)
    finally:
        if load is not None:
            subprocess.run(docker + ["python", "-c", "import pathlib,sys; pathlib.Path(sys.argv[1]).unlink(missing_ok=True)", marker])
            load.wait(timeout=15)
        if stopped:
            subprocess.run(["docker", "compose", "start", "worker"], check=True)
        save()
    scenarios = sorted({run["scenario"] for run in report["runs"] if run["status"] == "COMPLETED"})
    for scenario in scenarios:
        times = [run["elapsed_seconds"] for run in report["runs"] if run["scenario"] == scenario and run["status"] == "COMPLETED"]
        print(scenario, "median", round(statistics.median(times), 2), "seconds")
    print("Report:", output)


if __name__ == "__main__":
    main()
