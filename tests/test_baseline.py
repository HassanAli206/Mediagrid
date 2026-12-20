import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

from backend.api import app
from backend.worker import probe, process_next


class BaselineTest(unittest.TestCase):
    def setUp(self):
        directory = self.enter_temp_dir()
        self.folder = Path(directory)
        environment = patch.dict(os.environ, MEDIAGRID_DATA=directory, MEDIAGRID_TOKEN="demo")
        environment.start()
        self.addCleanup(environment.stop)
        self.client = TestClient(app, headers={"Authorization": "Bearer demo"})
        self.client.__enter__()
        self.addCleanup(self.client.__exit__, None, None, None)

    def enter_temp_dir(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        return temp.name

    def submit(self, content, preset="resize-720p"):
        return self.client.post("/api/v1/jobs", files={"file": ("lecture.mp4", content)},
                                data={"preset": preset})

    def test_submission(self):
        self.assertEqual(self.submit(b"media", "unknown").status_code, 422)
        self.assertEqual(self.submit(b"").status_code, 422)
        self.assertEqual(self.submit(b"media").status_code, 202)
        jobs = self.client.get("/api/v1/jobs").json()
        self.assertEqual(len(jobs), 1)
        url = "/api/v1/jobs/" + jobs[0]["id"]
        self.assertEqual(self.client.get(url + "/download").status_code, 409)
        self.assertEqual(self.client.get(url, headers={"Authorization": "Bearer wrong"}).status_code, 401)

    @unittest.skipUnless(shutil.which("ffmpeg") and shutil.which("ffprobe"), "requires FFmpeg tools")
    def test_media_round_trip(self):
        fixture = self.folder / "sample.mp4"
        subprocess.run(["ffmpeg", "-v", "error", "-f", "lavfi", "-i", "color=s=320x240:r=24",
                        "-f", "lavfi", "-i", "sine=frequency=440", "-t", "1", "-c:v", "libx264",
                        "-c:a", "aac", str(fixture)], check=True)
        job = self.submit(fixture.read_bytes()).json()["job_id"]
        self.assertTrue(process_next())
        url = "/api/v1/jobs/" + job
        self.assertEqual(self.client.get(url).json()["status"], "COMPLETED")
        response = self.client.get(url + "/download")
        self.assertEqual(response.status_code, 200)
        download = self.folder / "download.mp4"
        download.write_bytes(response.content)
        video, sound, duration = probe(download)
        self.assertEqual((video["width"], video["height"], sound["codec_name"]), (320, 240, "aac"))
        self.assertAlmostEqual(duration, 1, delta=0.5)
        invalid = self.submit(b"broken").json()["job_id"]
        self.assertTrue(process_next())
        self.assertEqual(self.client.get("/api/v1/jobs/" + invalid).json()["status"], "FAILED")
        self.assertFalse(process_next())

    @unittest.skipUnless(shutil.which("ffmpeg") and shutil.which("ffprobe"), "requires FFmpeg tools")
    def test_mov_and_mkv_inputs_and_no_audio(self):
        for extension in ("mov", "mkv"):
            with self.subTest(container=extension):
                fixture = self.folder / ("source." + extension)
                subprocess.run(["ffmpeg", "-v", "error", "-f", "lavfi", "-i",
                                "testsrc2=s=320x240:r=30000/1001", "-t", "1",
                                "-c:v", "libx264", "-pix_fmt", "yuv420p", str(fixture)], check=True)
                job = self.submit(fixture.read_bytes()).json()["job_id"]
                self.assertTrue(process_next())
                state = self.client.get("/api/v1/jobs/" + job).json()
                self.assertEqual(state["status"], "COMPLETED", state.get("error"))
                result = self.folder / ("result-" + extension + ".mp4")
                result.write_bytes(self.client.get("/api/v1/jobs/" + job + "/download").content)
                video, audio, duration = probe(result)
                self.assertEqual(video["codec_name"], "h264")
                self.assertIsNone(audio)
                self.assertAlmostEqual(duration, 1, delta=.5)

    @unittest.skipUnless(shutil.which("ffmpeg") and shutil.which("ffprobe"), "requires FFmpeg tools")
    def test_unsupported_mkv_codec_is_rejected(self):
        fixture = self.folder / "unsupported.mkv"
        subprocess.run(["ffmpeg", "-v", "error", "-f", "lavfi", "-i",
                        "testsrc2=s=320x240:r=24", "-t", "1", "-c:v", "mpeg4",
                        str(fixture)], check=True)
        job = self.submit(fixture.read_bytes()).json()["job_id"]
        self.assertTrue(process_next())
        state = self.client.get("/api/v1/jobs/" + job).json()
        self.assertEqual(state["status"], "FAILED")
        self.assertIn("MKV requires", state["error"])
        self.assertEqual(self.client.get("/api/v1/jobs/" + job + "/download").status_code, 409)
