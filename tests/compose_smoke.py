"""Run inside the API container against the live Compose services."""
import json
import os
import subprocess
import tempfile
import time
from pathlib import Path
from urllib.request import Request, urlopen
from uuid import uuid4


def request(path="", data=None, headers=None):
    headers = dict(headers or {})
    headers["Authorization"] = "Bearer " + os.environ["MEDIAGRID_TOKEN"]
    url = "http://127.0.0.1:8000/api/v1/jobs" + path
    with urlopen(Request(url, data=data, headers=headers), timeout=15) as response:
        return response.read()


with tempfile.TemporaryDirectory() as tmp:
    clip = Path(tmp) / "clip.mp4"
    subprocess.run(["ffmpeg", "-v", "error", "-f", "lavfi", "-i", "testsrc2=s=960x540:r=24",
                    "-f", "lavfi", "-i", "sine", "-t", "5", "-c:v", "libx264", "-threads", "1",
                    "-c:a", "aac", str(clip)], check=True)
    boundary = uuid4().hex
    prefix = (f'--{boundary}\r\nContent-Disposition: form-data; name="preset"\r\n\r\nresize-720p\r\n'
            f'--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="clip.mp4"\r\n'
            'Content-Type: video/mp4\r\n\r\n').encode()
    ids = []
    for fixture in (clip, Path("/app/frontend/dist/sample.mp4")):
        form = prefix + fixture.read_bytes() + f'\r\n--{boundary}--\r\n'.encode()
        ids.append(json.loads(request(data=form, headers={"Content-Type": f"multipart/form-data; boundary={boundary}"}))["job_id"])
    for job_id, expected in zip(ids, (1, 3)):
        path = "/" + job_id
        deadline = time.monotonic() + 180
        while time.monotonic() < deadline:
            state = json.loads(request(path))
            if state["status"] == "COMPLETED":
                break
            if state["status"] == "FAILED":
                raise RuntimeError(state["error"])
            time.sleep(0.5)
        else:
            raise TimeoutError(job_id)
        assert [s["idx"] for s in state["segments"]] == list(range(expected))
        assert all(s["status"] == "SUCCEEDED" and s["worker"] for s in state["segments"])
        clip.write_bytes(request(path + "/download"))
        subprocess.run(["ffmpeg", "-nostdin", "-v", "error", "-xerror", "-i", str(clip),
                        "-f", "null", "-"], check=True)
        print("Decoded completed job", job_id)
