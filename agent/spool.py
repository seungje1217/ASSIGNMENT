"""아직 못 보낸 스냅샷 큐(.tmp, 서버가 끊긴 동안의 파일). 내용은 파일, 순서와 메타데이터는 SQLite에 보관한다."""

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
            row = db.execute("SELECT id, kind, sha, size, filename FROM pending WHERE rel=? ORDER BY id DESC LIMIT 1",
                             (rel,)).fetchone()
            last = row and (row[1], row[2])
            # 아직 안 보낸 직전 사본. 새 내용이 그 뒤에 이어 쓴 것이면 바꿔 담아도 잃는 것이 없다.
            old = row if row and row[1] == "upsert" else None
            if deleted and last is None and known is None:
                return
            if deleted and last and last[0] == "delete":
                return
            if count >= self.max_events and (deleted or not old):
                raise RuntimeError("보관 큐의 이벤트 상한에 도달했습니다")
            filename, digest, size, mtime = "", "", 0, 0
            if not deleted:
                fd, name = tempfile.mkstemp(prefix="snapshot-", dir=self.directory)
                path = Path(name)
                try:
                    with os.fdopen(fd, "wb") as out, opener() as source:
                        mtime = os.fstat(source.fileno()).st_mtime_ns
                        hashed, head = hashlib.sha256(), hashlib.sha256()
                        while chunk := source.read(1024 * 1024):
                            if old and size < old[3]:
                                head.update(chunk[:old[3] - size])
                            size += len(chunk)
                            if used - (old[3] if old else 0) + size > self.max_bytes:
                                raise RuntimeError("보관 큐의 용량 상한에 도달했습니다")
                            out.write(chunk)
                            hashed.update(chunk)
                        out.flush()
                        os.fsync(out.fileno())
                    digest = hashed.hexdigest()
                    if last == ("upsert", digest) or (last is None and known and known["sha"] == digest):
                        path.unlink()
                        return
                    replace = old and size >= old[3] and head.hexdigest() == old[2]
                    if not replace and (used + size > self.max_bytes or count >= self.max_events):
                        raise RuntimeError("보관 큐의 용량·이벤트 상한에 도달했습니다")
                    filename = path.name
                    if replace:
                        db.execute("DELETE FROM pending WHERE id=?", (old[0],))
                    db.execute("INSERT INTO pending (rel,kind,filename,sha,size,mtime) VALUES (?,?,?,?,?,?)",
                               (rel, "upsert", filename, digest, size, mtime))
                    db.commit()
                    if replace:
                        try:
                            (self.directory / old[4]).unlink(missing_ok=True)
                        except OSError:
                            pass  # Windows에서 전송 중이면 다음 시작 때 정리
                except BaseException:
                    path.unlink(missing_ok=True)
                    raise
            else:
                db.execute("INSERT INTO pending (rel,kind,filename,sha,size,mtime) VALUES (?,?,?,?,?,?)",
                           (rel, "delete", filename, digest, size, mtime))

    def pending(self):
        with self.lock, self.connect() as db:
            db.row_factory = sqlite3.Row
            return [dict(row) for row in db.execute("SELECT * FROM pending ORDER BY id")]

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
