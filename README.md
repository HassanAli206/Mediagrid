# MediaGrid

The Docker stack splits uploaded MP4, MOV and H.264/AAC MKV video at available keyframes, transcodes the video segments on independent CPU workers and merges accepted outputs in index order. The finalizer encodes the original audio once and checks the result before publication. The React console receives job snapshots over a server-sent event stream.

## Run the Docker development stack

From PowerShell with Docker Desktop running:

```powershell
python scripts/init_env.py
docker compose up -d --build --scale worker=2
docker compose ps
(Get-Content .env | Where-Object { $_ -like 'MEDIAGRID_TOKEN=*' }).Substring(16) | Set-Clipboard
```

Open [the processing dashboard](http://localhost:8000), paste the copied token and choose **Run sample**. The bundled 66-second test signal has frequent keyframes and produces three segments at the default 30-second target. Alternatively, choose an MP4, pick an output preset and select **Start processing**. The job monitor shows each segment's worker ID, attempt count and committed state. Completed jobs offer playback and download. Existing whole-video results are also available in job history. The [API console](http://localhost:8000/docs) remains available.

Preparation and finalization run on the coordinator host and use renewable leases with guarded commits. Each segment assignment has a unique attempt ID and a renewable database deadline. Workers upload to unique MinIO keys and commit each accepted segment independently. An interrupted segment can run again, up to three attempts. The target partition length is configurable through the worker environment variable `MEDIAGRID_SEGMENT_SECONDS`. Sparse keyframes can produce longer segments or a single segment. Workers report every two seconds in the Docker deployment. Open **Worker fleet** to see CPU usage, available memory, the current activity, free slots and the last heartbeat. Each container has one processing slot and a default two-core quota (override with `MEDIAGRID_WORKER_CPUS`). CPU utilization uses the larger of host utilization and the container's cgroup-v2 CPU usage relative to its capacity. When a container memory limit is set, available memory is bounded by both that limit and available host memory.

Choose **Round-robin** or **Resource-aware** before uploading or running the sample. Round-robin rotates through eligible worker IDs. Resource-aware weights normalized free CPU cores at 50%, available-memory ratio at 30% and free-slot ratio at 20%. Ties rotate. A worker needs an idle slot, at least 128 MiB available and a heartbeat less than 20 seconds old. Preparation and merging also occupy a slot.

Expand any entry in **Assignment history** to inspect the decision-time telemetry and the attempt outcome. Segment leases default to 30 seconds and renew with worker heartbeats. Set `MEDIAGRID_LEASE_SECONDS` consistently on all workers to change the duration (minimum six seconds). Once a deadline passes, another worker can retry the segment. Assignment history shows the expired attempt, its replacement and the time a late result was rejected. Jobs created before this feature retain their existing segment summaries.

Run `python scripts/compare_policies.py` from the project directory with both Docker workers running to compare the same sample and preset sequentially. The script places a bounded single-core load in worker 1, prints the elapsed time and assignments, and removes the load. Times include upload, queueing, processing, merge and polling. Run on an otherwise idle cluster and repeat trials before drawing performance conclusions.

For a one-worker versus two-worker comparison on the coordinator and one remote machine, run `python scripts/benchmark.py --repetitions 3` from the coordinator. It stops the local worker for the single remote-worker baseline, restarts it for two-worker runs, then compares both policies while loading the local worker. It saves individual timings, worker snapshots, segment assignments and retry histories in an ignored `.mediagrid/benchmark-*.json` file. Use `--video path/to/lecture.mp4` and `--preset resize-720p` to benchmark another lecture. Elapsed time includes upload, preparation, processing, merging and polling. The single-worker baseline uses the remote machine, and loaded-policy comparisons alternate the two policies. Start with exactly two idle workers and no active jobs.

In one local comparison with two two-core workers, round-robin finished in 29.62 s and resource-aware in 28.97 s. Round-robin sent segment 1 to the loaded worker. Resource-aware sent segment 1 to the other worker. Both runs used the loaded worker for one of the three segments. The sample size was one job per policy.

To submit two generated clips and decode both downloads through the running API:

```powershell
Get-Content -Raw tests/compose_smoke.py | docker compose exec -T api python -
```

Use `docker compose stop` to stop the services. The named volumes retain job history and media. Keep the same credentials when restarting. The Docker database starts with its own job history.

## Verify freeze recovery

With two idle local workers, run `python tests/compose_freeze.py` in the project directory. It submits the sample, observes a lease renewal, waits for an accepted segment, then pauses a busy container. It checks that the remaining worker completes the job, decodes the published output, resumes the paused container and verifies that the late report leaves the output checksum unchanged.

## Run one worker on a second machine

Use the same project revision on both machines and a trusted private LAN or VPN. Remote workers connect to the coordinator API on TCP 18001 using the worker credential. Run `python scripts/init_env.py` on the coordinator to generate a worker token in its existing `.env`. Copy `MEDIAGRID_WORKER_TOKEN` and `MEDIAGRID_LAN_IP` to the remote worker's `.env`. Keep the database, storage and dashboard credentials on the coordinator. Worker traffic uses HTTP, so use an encrypted private VPN when traversing untrusted networks.

The worker token is shared across the worker fleet and grants worker operations. Limit access to that token to trusted worker operators. The coordinator controls assignment, streams the input for an active attempt, validates uploaded media, and accepts output only while the attempt lease remains valid. Preparation and finalization run on the coordinator host.

Job stage, segment and attempt changes are recorded transactionally in PostgreSQL. The job event stream accepts `Last-Event-ID` for replay, and also sends a current snapshot after connecting. The standalone SQLite mode uses snapshots without durable event replay.

1. Set `MEDIAGRID_LAN_IP` on both machines to the coordinator's reachable private IPv4 address. On the coordinator, once current jobs finish, run `docker compose -f compose.yaml -f compose.lan.yaml up -d --build --scale worker=1`.
2. From the project directory on the second machine, run `docker compose -f compose.worker.yaml up -d --build`.
3. On the coordinator, check **Worker fleet** for two online workers. Match their IDs against `docker compose exec worker hostname` on the coordinator and `docker compose -f compose.worker.yaml exec worker hostname` on the second machine.
4. Run `python scripts/compare_policies.py` on the coordinator to compare both policies with load on its local worker. Use the recorded IDs to confirm which hardware processed each segment.

## Run the standalone baseline on Windows

Use Python 3.10 or newer and an FFmpeg build with FFprobe, libx264 and AAC. Both executables must be on the worker's PATH. In PowerShell, from the project directory:

```powershell
python -m venv .venv
.\.venv\Scripts\python -m pip install -r requirements.txt
$env:MEDIAGRID_TOKEN = .\.venv\Scripts\python -c "import secrets; print(secrets.token_urlsafe(32))"
$env:MEDIAGRID_TOKEN | Set-Clipboard
.\.venv\Scripts\python -m uvicorn backend.api:app --host 127.0.0.1 --port 8000
```

In a second terminal in the same directory:

```powershell
.\.venv\Scripts\python -m backend.worker
```

On this checkout, the test binaries are also available locally. To use them, run the following in the worker or test terminal before starting Python:

```powershell
$env:PATH = (Resolve-Path '.tools/npm/node_modules/@ffmpeg-installer/win32-x64').Path + ';' + (Resolve-Path '.tools/npm/node_modules/@ffprobe-installer/win32-x64').Path + ';' + $env:PATH
```

Open [the local API console](http://127.0.0.1:8000/docs), select **Authorize**, and paste the token. Submit a lecture MP4 with `POST /api/v1/jobs` using `resize-720p`, `compress-1080p` or `transcode-mp4`. Copy the returned job ID into `GET /api/v1/jobs/{job_id}` to check its state. Once it reaches `COMPLETED`, use the download endpoint. Invalid media reaches `FAILED` with an error message. The audio track is optional.

## Storage and scope

This local, single-owner baseline uses SQLite and files in `.mediagrid/`. Set `MEDIAGRID_DATA` to the same absolute directory in both terminals to change the location. Restarting the worker requeues interrupted jobs and preserves completed outputs. Restarting the API preserves job history. The application accepts files up to 512 MiB and retains uploads and results on disk. The multipart parser may spool requests before the application checks their size. Keep the API on loopback for this milestone.

The Docker stack above uses PostgreSQL and MinIO. The standalone baseline is useful for comparing results against the segmented Docker pipeline.

## Verify

With FFmpeg and FFprobe on PATH, run the integration tests from the repository root:

```powershell
.\.venv\Scripts\python -m pip install httpx==0.28.1
.\.venv\Scripts\python -m unittest discover -s tests -v
```
