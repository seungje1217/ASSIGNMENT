"""짧게 존재하는 .tmp의 스냅샷 큐. 내용은 파일, 순서와 메타데이터는 SQLite에 보관한다."""

import hashlib
from contextlib import contextmanager
import os
import sqlite3
import tempfile
import threading
from pathlib import Path


class SnapshotQueue:
    def __init__(self, directory, max_bytes=64 * 1024 * 1024, max_events=4096):
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)
        self.max_bytes, self.max_events = max_bytes, max_events
        self.lock = threading.Lock()
        with self.connect() as db:
            db.execute("CREATE TABLE IF NOT EXISTS pending "
                       "(id INTEGER PRIMARY KEY AUTOINCREMENT, rel TEXT, kind TEXT, "
                       "filename TEXT, sha TEXT, size INTEGER, mtime INTEGER)")
            referenced = {r[0] for r in db.execute("SELECT filename FROM pending")}
        for path in self.directory.glob("snapshot-*"):
            if path.name not in referenced:
                path.unlink()  # DB에 기록하기 전에 프로세스가 종료된 사본

    @contextmanager
    def connect(self):
        db = sqlite3.connect(self.directory / "queue.sqlite3")
        try:
            with db:
                yield db
        finally:
            db.close()

    def capture(self, rel, opener, deleted=False, known=None):
        with self.lock, self.connect() as db:
            count, used = db.execute("SELECT COUNT(*), COALESCE(SUM(size), 0) FROM pending").fetchone()
            last = db.execute("SELECT kind, sha FROM pending WHERE rel=? ORDER BY id DESC LIMIT 1",
                              (rel,)).fetchone()
            if deleted and last is None and known is None:
                return
            if deleted and last and last[0] == "delete":
                return
            if count >= self.max_events:
                raise RuntimeError(".tmp 보관 큐의 이벤트 상한에 도달했습니다")
            filename, digest, size, mtime = "", "", 0, 0
            if not deleted:
                fd, name = tempfile.mkstemp(prefix="snapshot-", dir=self.directory)
                path = Path(name)
                try:
                    with os.fdopen(fd, "wb") as out, opener() as source:
                        mtime = os.fstat(source.fileno()).st_mtime_ns
                        hashed = hashlib.sha256()
                        while chunk := source.read(1024 * 1024):
                            size += len(chunk)
                            if used + size > self.max_bytes:
                                raise RuntimeError(".tmp 보관 큐의 용량 상한에 도달했습니다")
                            out.write(chunk)
                            hashed.update(chunk)
                        out.flush()
                        os.fsync(out.fileno())
                    digest = hashed.hexdigest()
                    if last == ("upsert", digest) or (last is None and known and known["sha"] == digest):
                        path.unlink()
                        return
                    filename = path.name
                    db.execute("INSERT INTO pending (rel,kind,filename,sha,size,mtime) VALUES (?,?,?,?,?,?)",
                               (rel, "upsert", filename, digest, size, mtime))
                    db.commit()
                except BaseException:
                    path.unlink(missing_ok=True)
                    raise
            else:
                db.execute("INSERT INTO pending (rel,kind,filename,sha,size,mtime) VALUES (?,?,?,?,?,?)",
                           (rel, "delete", filename, digest, size, mtime))

    def first(self):
        with self.lock, self.connect() as db:
            db.row_factory = sqlite3.Row
            row = db.execute("SELECT * FROM pending ORDER BY id LIMIT 1").fetchone()
            return dict(row) if row else None

    def acknowledge(self, entry_id):
        with self.lock, self.connect() as db:
            row = db.execute("SELECT filename FROM pending WHERE id=?", (entry_id,)).fetchone()
            db.execute("DELETE FROM pending WHERE id=?", (entry_id,))
            db.commit()
            if row and row[0]:
                (self.directory / row[0]).unlink(missing_ok=True)

    def count(self):
        with self.lock, self.connect() as db:
            return db.execute("SELECT COUNT(*) FROM pending").fetchone()[0]
