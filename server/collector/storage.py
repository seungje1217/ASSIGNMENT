"""내용 주소 저장소: 파일 이름이 원본의 sha256이라 같은 내용은 한 번만 저장되고, gzip으로 압축한다.

큰 파일도 메모리에 통째로 올리지 않도록 모두 조각 단위로 읽고 쓴다.
"""

import gzip
import hashlib
import os
import tempfile

from django.conf import settings

CHUNK = 1024 * 1024


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def iter_chunks(f):
    return iter(lambda: f.read(CHUNK), b"")


def file_sha256(path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter_chunks(f):
            digest.update(chunk)
    return digest.hexdigest()


def blob_path(sha: str):
    return settings.STORAGE_ROOT / "blobs" / sha[:2] / sha


def spool_path(device_name: str, event_id):
    return settings.STORAGE_ROOT / "spool" / f"{device_name}-{event_id}"


def part_path(device_name: str, payload_sha: str):
    """조각 업로드가 쌓이는 파일."""
    return settings.STORAGE_ROOT / "parts" / f"{device_name}-{payload_sha}"


def write_atomic(path, data: bytes):
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=path.parent)
    with os.fdopen(fd, "wb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def put_blob(sources, expected_sha: str) -> bool:
    """sources(읽기용 파일들)를 이어 붙여 압축 저장한다. 해시가 다르면 아무것도 남기지 않는다."""
    target = blob_path(expected_sha)
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=target.parent)
    digest = hashlib.sha256()
    try:
        with os.fdopen(fd, "wb") as raw:
            with gzip.GzipFile(fileobj=raw, mode="wb", compresslevel=6, mtime=0) as out:
                for source in sources:
                    for chunk in iter_chunks(source):
                        digest.update(chunk)
                        out.write(chunk)
            raw.flush()
            os.fsync(raw.fileno())
        if digest.hexdigest() != expected_sha:
            return False
        os.replace(tmp, target)
        return True
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)


def open_blob(sha: str):
    return gzip.open(blob_path(sha), "rb")


def blob_size(sha: str) -> int:
    with open_blob(sha) as f:
        return sum(len(chunk) for chunk in iter_chunks(f))


def read_blob(sha: str) -> bytes:
    with open_blob(sha) as f:
        return f.read()
