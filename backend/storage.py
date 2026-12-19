import os
import shutil
from contextlib import contextmanager
from functools import lru_cache
from pathlib import Path
from tempfile import TemporaryDirectory

from .jobs import root

BUCKET = "mediagrid"


def shared():
    return bool(os.environ.get("MEDIAGRID_S3"))


@lru_cache(maxsize=1)
def client():
    import boto3
    return boto3.client("s3", endpoint_url=os.environ["MEDIAGRID_S3"])


def initialize():
    if shared():
        from botocore.exceptions import ClientError
        try:
            client().head_bucket(Bucket=BUCKET)
        except ClientError as exc:
            if exc.response["ResponseMetadata"]["HTTPStatusCode"] != 404:
                raise
            client().create_bucket(Bucket=BUCKET)


def key(job_id, filename):
    return f"jobs/{job_id}/{filename}"


def save_source(job_id, stream):
    if shared():
        client().upload_fileobj(stream, BUCKET, key(job_id, "source.mp4"))
    else:
        folder = root() / job_id
        folder.mkdir()
        with (folder / "source.mp4").open("xb") as dest:
            shutil.copyfileobj(stream, dest, length=1024 * 1024)


@contextmanager
def workspace(job_id, output_key):
    if shared():
        with TemporaryDirectory() as temp:
            folder = Path(temp)
            client().download_file(BUCKET, key(job_id, "source.mp4"), str(folder / "source.mp4"))
            yield folder
            client().upload_file(str(folder / "output.mp4"), BUCKET, output_key)
    else:
        folder = root() / job_id
        try:
            yield folder
        finally:
            (folder / "processing.mp4").unlink(missing_ok=True)
