"""장비 PC Agent: 폴더를 감시해 변경분을 Data Server로 보낸다(단방향 HTTP).

설계
- 일반 파일은 전송 시점의 실제 내용과 마지막 수신 상태를 비교한다.
- 짧게 존재하는 .tmp는 watchdog 이벤트를 받을 때 내용을 먼저 보관한다.
- 평소에는 지문만 저장한다. 내용 사본은 .tmp와 서버가 끊긴 동안의 파일만 상한이 있는 디스크 큐에 둔다.
- 서버가 202로 받은 뒤에야 상태를 갱신하므로, 끊겨 있던 변경은 복구 후 다시 보낸다.
"""

import argparse
from contextlib import contextmanager
import hashlib
import hmac
import json
import logging
import os
import socket
import ssl
import stat
import sys
import threading
import time
import unicodedata
import urllib.error
import urllib.request
import uuid
from pathlib import Path
from urllib.parse import quote, urlencode

from watchdog.events import FileSystemEventHandler
from watchdog.observers import Observer

from spool import SnapshotQueue

log = logging.getLogger("agent")
IGNORED = {".DS_Store", "Thumbs.db"}
CHUNK_SIZE = 4 * 1024 * 1024  # 이보다 크면 나눠 보낸다


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def hash_file(path, size, split, opener=open):
    """파일의 앞 size바이트를 한 번만 읽어 (전체, 앞 split바이트, 나머지) 해시를 구한다."""
    full, head, tail = hashlib.sha256(), hashlib.sha256(), hashlib.sha256()
    position = 0
    with opener(path, "rb") as f:
        while position < size:
            chunk = f.read(min(1024 * 1024, size - position))
            if not chunk:
                raise RuntimeError("읽는 동안 파일이 줄었습니다")
            cut = max(0, min(len(chunk), split - position))
            full.update(chunk)
            head.update(chunk[:cut])
            tail.update(chunk[cut:])
            position += len(chunk)
    return full.hexdigest(), head.hexdigest(), tail.hexdigest()


class Client:
    def __init__(self, server, device, key, cafile=None):
        self.server, self.device, self.key = server.rstrip("/"), device, key
        # HTTPS에서 사설 인증서를 쓰면 cafile로 신뢰할 인증서를 지정한다. 검증은 끄지 않는다.
        self.context = ssl.create_default_context(cafile=cafile) if cafile else None

    def post(self, path, body=b""):
        """(HTTP 상태 코드, 응답 본문)을 돌려준다. 연결 자체가 안 되면 OSError."""
        timestamp = str(int(time.time()))
        message = "\n".join([timestamp, "POST", path, sha256(body)])
        request = urllib.request.Request(
            self.server + path,
            data=body,
            method="POST",
            headers={
                "Content-Type": "application/octet-stream",
                "X-Device": self.device,
                "X-Timestamp": timestamp,
                "X-Signature": hmac.new(self.key.encode(), message.encode(), hashlib.sha256).hexdigest(),
            },
        )
        try:
            with urllib.request.urlopen(request, timeout=30, context=self.context) as response:
                return response.status, response.read()
        except urllib.error.HTTPError as e:
            return e.code, b""

    def put_chunk(self, payload_sha, offset, data) -> int:
        return self.post("/api/chunks/?" + urlencode({"payload": payload_sha, "offset": offset}), data)[0]

    def send(self, kind, rel, body=b"", sha="", base="", staged="") -> int:
        query = {"event_id": str(uuid.uuid4()), "kind": kind, "path": rel}
        if sha:
            query["sha256"] = sha
        if base:
            query["base_sha256"] = base
        if staged:
            query["staged"] = staged
        return self.post("/api/events/?" + urlencode(query, quote_via=quote), body)[0]


class Agent:
    def __init__(self, root, client, state_file, settle=1.0, tmp_settle=1.0, max_wait=10.0,
                 spool_max_bytes=64 * 1024 * 1024, spool_max_events=4096):
        self.root, self.client, self.state_file = Path(root).resolve(), client, Path(state_file)
        self.settle, self.tmp_settle, self.max_wait = settle, tmp_settle, max_wait
        # rel -> None(폴더) | {"sha", "size", "mtime"}
        self.state = json.loads(self.state_file.read_text()) if self.state_file.exists() else {}
        self.journal, self.journaled = self.state_file.with_suffix(".journal"), 0
        if self.journal.exists():
            self.replay_journal()
        self.dirty = {}  # rel -> [처음 감지 시각, 마지막 감지 시각]
        self.lock = threading.Lock()
        self.error = ""
        self.chunk_size = CHUNK_SIZE
        self.epoch_file = self.state_file.with_suffix(".epoch")
        self.requests = []  # 서버가 heartbeat 응답으로 보낸 (epoch, 재전송 경로)
        self.snapshots = SnapshotQueue(self.state_file.with_suffix(".spool"),
                                       spool_max_bytes, spool_max_events)
        self.capture_error = ""
        self.uploaded = {}  # 조각 전송 중인 payload sha -> 서버가 받은 바이트 수

    @contextmanager
    def open_source(self, path, mode="rb"):
        """POSIX에서는 상위 폴더까지 링크 없이 열고, Windows에서도 읽기 전후 경로를 검증한다."""
        path = Path(path)
        if self.rel(path) is None or not path.resolve().is_relative_to(self.root):
            raise RuntimeError("감시 폴더 밖의 경로 또는 심볼릭 링크입니다")
        if os.open in os.supports_dir_fd and hasattr(os, "O_NOFOLLOW"):
            directory = os.open(self.root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            try:
                parts = path.relative_to(self.root).parts
                for part in parts[:-1]:
                    child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=directory)
                    os.close(directory)
                    directory = child
                fd = os.open(parts[-1], os.O_RDONLY | os.O_NOFOLLOW, dir_fd=directory)
            finally:
                os.close(directory)
            source = os.fdopen(fd, "rb")
        else:
            source = open(path, mode)
        with source:
            opened = os.fstat(source.fileno())
            if (not stat.S_ISREG(opened.st_mode) or self.rel(path) is None
                    or not path.resolve().is_relative_to(self.root)
                    or not os.path.samestat(opened, path.stat())):
                raise RuntimeError("읽기 전에 파일 경로가 변경되었습니다")
            yield source

    def rel(self, path):
        path = Path(os.fsdecode(path))
        if path.name in IGNORED or not path.is_relative_to(self.root) or path == self.root:
            return None
        # 심볼릭 링크를 따라가면 감시 폴더 밖의 파일이 업로드될 수 있다.
        current = path
        while current != self.root:
            if current.is_symlink():
                return None
            current = current.parent
        return unicodedata.normalize("NFC", path.relative_to(self.root).as_posix())

    def mark(self, rel):
        if rel is None:
            return
        now = time.monotonic()
        with self.lock:
            self.dirty.setdefault(rel, [now, now])[1] = now
        if rel.lower().endswith(".tmp"):
            self.snapshot_now(rel)

    def snapshot_now(self, rel):
        """지금 내용을(없으면 삭제를) 큐에 담는다. False면 담지 못했으니 원본에서 직접 보내야 한다."""
        path = self.root / rel
        if self.rel(path) is None or path.is_dir() or (rel in self.state and self.state[rel] is None
                                                       and not path.exists()):
            return False
        try:
            # 상한보다 큰 파일은 복사하지 않고 원본에서 조각으로 보낸다.
            if path.exists() and path.stat().st_size > self.snapshots.max_bytes:
                return False
            self.snapshots.capture(rel, lambda: self.open_source(path), deleted=not path.exists(),
                                   known=self.state.get(rel))
            if self.capture_error.startswith(rel + ":"):
                self.capture_error = ""
            return True
        except FileNotFoundError:
            # OS가 이벤트를 전달하기 전에 이미 사라졌다면 내용은 복구할 수 없다.
            self.capture_error = f"{rel}: 스냅샷 전에 파일이 사라졌습니다"
        except (OSError, RuntimeError) as e:
            self.capture_error = f"{rel}: {e}"[:300]
            log.warning("사본 보관 실패 %s", self.capture_error)
        return False

    def scan(self):
        """시작할 때와 주기적으로 전체를 비교한다. 감시 이벤트를 놓쳐도(네트워크 드라이브, 재시작) 복구된다."""
        if not self.root.is_dir():
            # 드라이브 연결이 끊긴 상태를 "전부 삭제됨"으로 보내면 안 된다.
            self.error = "감시 폴더에 접근할 수 없습니다"
            return
        seen = set()
        for path in self.root.rglob("*"):
            rel = self.rel(path)
            if rel is None:
                continue
            seen.add(rel)
            try:
                stat = path.stat()
            except OSError:
                continue
            known = self.state.get(rel)
            if path.is_dir():
                changed = rel not in self.state or known is not None
            else:
                changed = not known or (known["size"], known["mtime"]) != (stat.st_size, stat.st_mtime_ns)
            if changed:
                self.mark(rel)
        for rel in set(self.state) - seen:
            self.mark(rel)

    def due(self, now):
        with self.lock:
            ready = []
            for rel, (first, last) in self.dirty.items():
                # .tmp 내용은 mark 시점에 이미 보관되어 안정화 대기 중 삭제되어도 남는다.
                if rel.lower().endswith(".tmp"):
                    if now - last >= self.tmp_settle or now - first >= 3 * self.max_wait:
                        ready.append(rel)
                # 로그처럼 쓰기가 멈추지 않는 파일은 max_wait마다 한 번은 보낸다.
                elif now - last >= self.settle or now - first >= self.max_wait:
                    ready.append(rel)
        return sorted(ready, key=lambda r: (-r.count("/"), r))  # 하위 파일 먼저

    def apply_server_requests(self):
        """heartbeat 스레드가 받은 요청을 상태를 다루는 스레드에서 반영한다."""
        with self.lock:
            requests, self.requests = self.requests, []
        for epoch, resend in requests:
            known = self.epoch_file.read_text() if self.epoch_file.exists() else ""
            if epoch != known:
                if known:
                    log.info("서버가 초기화되어 전체를 다시 보냅니다")
                    self.state = {}
                    self.save()
                    self.scan()
                self.epoch_file.parent.mkdir(parents=True, exist_ok=True)
                self.epoch_file.write_text(epoch)
            for rel in resend:
                log.info("서버 처리 실패, 다시 보냄: %s", rel)
                # 지문을 지워 파일이 있으면 전체 업로드, 없으면 삭제를 보내게 한다.
                self.state[rel] = {"sha": "", "size": 0, "mtime": 0}
                self.mark(rel)

    def flush(self):
        self.apply_server_requests()
        ready = self.due(time.monotonic())
        with self.lock:
            writing = set(self.dirty) - set(ready)  # 아직 쓰는 중: 사본을 합칠 수 있게 기다린다
        try:
            blocked = self.flush_snapshots(writing)
        except urllib.error.URLError as e:
            self.error = f"서버 연결 실패: {e}"[:300]
            self.stash(ready)
            return
        if not self.root.is_dir():
            return
        for index, rel in enumerate(ready):
            if rel in blocked:
                continue  # 앞선 사본이 먼저 가야 순서가 유지된다
            with self.lock:
                entry = self.dirty.pop(rel)
            try:
                path = self.root / rel
                if rel.lower().endswith(".tmp") and self.snapshot_now(rel):
                    blocked |= self.flush_snapshots(writing)
                else:
                    self.sync(rel)
                    if self.capture_error.startswith(rel + ":"):
                        self.capture_error = ""  # 원본에서 직접 보냈다
                if not blocked:
                    self.error = ""
            except (OSError, RuntimeError) as e:
                with self.lock:
                    self.dirty.setdefault(rel, entry)  # 다음 주기에 재시도
                self.error = f"{rel}: {e}"[:300]
                log.warning("전송 보류 %s", self.error)
                if isinstance(e, urllib.error.URLError):
                    self.stash(ready[index:])
                    return  # 서버에 닿지 않으면 나머지도 다음에

    def stash(self, rels):
        """서버가 끊긴 동안의 중간본을 남긴다. 상한을 넘으면 원래대로 최신 내용만 나중에 보낸다."""
        for rel in rels:
            if (self.root / rel).is_dir() or (rel in self.state and self.state[rel] is None):
                continue  # 폴더는 연결된 뒤 현재 상태를 보낸다
            if self.snapshot_now(rel):
                with self.lock:
                    self.dirty.pop(rel, None)

    def flush_snapshots(self, writing=()):
        """큐를 순서대로 보낸다. 거절된 경로만 남기고 나머지는 계속 보내며, 못 보낸 경로를 돌려준다."""
        blocked = set()
        for entry in self.snapshots.pending():
            rel = entry["rel"]
            if rel in blocked or rel in writing:
                blocked.add(rel)
                continue
            try:
                if entry["kind"] == "delete":
                    self.send("delete", rel)
                    self.state.pop(rel, None)
                else:
                    path = self.snapshots.directory / entry["filename"]
                    if not self.upload("upsert", rel, path, 0, entry["size"], entry["sha"], entry["sha"],
                                       snapshot=True):
                        raise RuntimeError("서버 응답 409")
                    self.remember_file(rel, entry["sha"], entry["size"], entry["mtime"])
            except urllib.error.URLError:
                raise
            except (OSError, RuntimeError) as e:
                blocked.add(rel)
                self.error = f"사본 전송 보류 {rel}: {e}"[:300]
                log.warning(self.error)
                continue
            self.save(rel)
            self.snapshots.acknowledge(entry["id"])
            if not blocked:
                self.error = ""
        return blocked

    def send(self, kind, rel, size=None, **kwargs):
        status = self.client.send(kind, rel, **kwargs)
        if status == 409:
            return False
        if status != 202:
            raise RuntimeError(f"서버 응답 {status}")
        log.info("%-6s %s (%d B)", kind, rel, len(kwargs.get("body", b"")) if size is None else size)
        return True

    def sync(self, rel):
        path = self.root / rel
        if self.rel(path) is None:
            # 추적하던 파일 또는 상위 폴더가 링크로 바뀌어도 내용을 읽지 않는다.
            if rel in self.state:
                self.send("rmdir" if self.state[rel] is None else "delete", rel)
                del self.state[rel]
                self.save(rel)
            return
        if path.is_file():
            self.sync_file(rel, path)
            return
        if path.is_dir():
            if self.state.get(rel):  # 같은 이름의 파일이 폴더로 바뀜
                self.send("delete", rel)
            if rel in self.state and self.state[rel] is None:
                return
            self.send("mkdir", rel)
            self.state[rel] = None
        elif rel in self.state:
            self.send("rmdir" if self.state[rel] is None else "delete", rel)
            del self.state[rel]
        else:
            return  # 보내기 전에 생겼다 사라진 파일
        self.save(rel)

    def sync_file(self, rel, path):
        before = path.stat()
        known = self.state.get(rel)
        size = before.st_size
        split = known["size"] if known and 0 < known["size"] < size else 0
        digest, head, tail = hash_file(path, size, split, self.open_source)
        after = path.stat()
        # 앞부분이 이전 내용 그대로면 늘어난 부분만 보낸다(확장자가 아니라 내용으로 판단).
        appended = split > 0 and head == known["sha"]
        if not appended and (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
            self.mark(rel)  # 읽는 동안 바뀜: 쓰기가 끝난 뒤 다시
            return
        if not known or known["sha"] != digest:
            sent = appended and self.upload("append", rel, path, split, size, tail, digest, known["sha"])
            if not sent and not self.upload("upsert", rel, path, 0, size, digest, digest):
                raise RuntimeError("서버 응답 409")
        self.remember_file(rel, digest, size, before.st_mtime_ns)
        self.save(rel)

    def remember_file(self, rel, digest, size, mtime):
        if rel in self.state and self.state[rel] is None:
            # 서버가 삭제 처리한 자식이 같은 내용으로 다시 생겨도 새 파일로 전송한다.
            prefix = rel + "/"
            for child in [path for path in self.state if path.startswith(prefix)]:
                del self.state[child]
                self.save(child)
        self.state[rel] = {"sha": digest, "size": size, "mtime": mtime}

    def upload(self, kind, rel, path, start, end, payload_sha, sha, base="", snapshot=False):
        """파일의 [start, end) 구간을 보낸다. 크면 조각으로 올린 뒤 이벤트를 확정한다."""
        with (open(path, "rb") if snapshot else self.open_source(path)) as f:
            f.seek(start)
            if end - start <= self.chunk_size:
                data = f.read(end - start)
                if sha256(data) != payload_sha:
                    raise RuntimeError("보내는 동안 내용이 바뀌었습니다")
                return self.send(kind, rel, body=data, sha=sha, base=base)
            # 끊겼던 전송은 서버가 받은 데까지 건너뛰고 이어서 보낸다.
            for offset in range(self.uploaded.get(payload_sha, 0), end - start, self.chunk_size):
                f.seek(start + offset)
                data = f.read(min(self.chunk_size, end - start - offset))
                status = self.client.put_chunk(payload_sha, offset, data)
                if status != 200:
                    self.uploaded.pop(payload_sha, None)  # 서버에 앞 조각이 없으면 처음부터
                    raise RuntimeError(f"조각 전송 실패 {status}")
                self.uploaded[payload_sha] = offset + len(data)
        try:
            sent = self.send(kind, rel, size=end - start, sha=sha, base=base, staged=payload_sha)
        except RuntimeError:  # 422 등: 서버의 조각을 믿을 수 없으니 다음에는 처음부터
            self.uploaded.pop(payload_sha, None)
            raise
        self.uploaded.pop(payload_sha, None)
        return sent

    def save(self, rel=None):
        """바뀐 항목만 journal에 덧붙인다. 매번 전체를 다시 쓰면 파일이 많을 때 느려진다."""
        self.state_file.parent.mkdir(parents=True, exist_ok=True)
        if rel is not None and self.journaled < max(1000, len(self.state)):
            with open(self.journal, "a", encoding="utf-8") as f:
                f.write(json.dumps([rel, self.state[rel]] if rel in self.state else [rel]) + "\n")
            self.journaled += 1
            return
        tmp = self.state_file.with_suffix(".new")
        tmp.write_text(json.dumps(self.state))
        os.replace(tmp, self.state_file)
        self.journal.unlink(missing_ok=True)
        self.journaled = 0

    def replay_journal(self):
        for line in self.journal.read_text(encoding="utf-8").splitlines():
            try:
                rel, *value = json.loads(line)
            except ValueError:
                break  # 쓰다가 꺼진 마지막 줄
            if value:
                self.state[rel] = value[0]
            else:
                self.state.pop(rel, None)
        self.save()

    def heartbeat_forever(self, interval, stop):
        while not stop.is_set():
            body = json.dumps({"host": socket.gethostname(),
                               "pending": len(self.dirty) + self.snapshots.count(),
                               "error": self.capture_error or self.error})
            try:
                status, reply = self.client.post("/api/heartbeat/", body.encode())
                if status != 200:
                    log.warning("heartbeat 거부: %s", status)
                else:
                    data = json.loads(reply)
                    with self.lock:
                        self.requests.append((data["epoch"], data["resend"]))
            except (OSError, ValueError, KeyError) as e:
                log.warning("heartbeat 실패: %s", e)
            stop.wait(interval)

    def run(self, stop=None, rescan_interval=30.0, heartbeat_interval=5.0):
        """stop 이벤트가 설정되거나 Ctrl+C를 누를 때까지 감시한다."""
        stop = stop or threading.Event()
        agent = self

        class Handler(FileSystemEventHandler):
            def on_any_event(self, event):
                if event.event_type in ("opened", "closed_no_write"):
                    return
                for p in (event.src_path, event.dest_path):
                    if p:
                        agent.mark(agent.rel(p))

        observer = Observer()
        observer.schedule(Handler(), str(self.root), recursive=True)
        observer.start()
        threading.Thread(target=self.heartbeat_forever, args=(heartbeat_interval, stop), daemon=True).start()
        log.info("감시 시작: %s", self.root)
        next_scan = 0.0
        try:
            while not stop.is_set():
                if time.monotonic() >= next_scan:
                    self.scan()
                    next_scan = time.monotonic() + rescan_interval
                self.flush()
                stop.wait(2.0 if self.error else 0.2)
        except KeyboardInterrupt:
            pass
        finally:
            stop.set()
            observer.stop()
            observer.join()


def main():
    # 한글을 표현할 수 없는 콘솔(영문 Windows 등)에서도 죽지 않고 ?로 출력한다.
    for stream in (sys.stdout, sys.stderr):
        if stream:
            stream.reconfigure(errors="replace")
    parser = argparse.ArgumentParser(description="장비 데이터 수집 Agent")
    parser.add_argument("--device", required=True, help="장비 이름 (예: eqA)")
    parser.add_argument("--root", help="감시 폴더 (기본: T_drive/<장비>)")
    parser.add_argument("--server", default="http://127.0.0.1:8000")
    parser.add_argument("--key", default=os.environ.get("AGENT_KEY"), help="장비 API 키 (또는 AGENT_KEY)")
    parser.add_argument("--state", help="상태 파일 (기본: .agent_state/<장비>.json)")
    parser.add_argument("--cafile", help="HTTPS 서버의 인증서(사설 인증서일 때)")
    parser.add_argument("--tmp-settle", type=float, default=1.0, help=".tmp 재확인 대기(초), 최초 감지는 즉시 보관")
    parser.add_argument("--spool-max-mb", type=int, default=64, help="보관 큐(.tmp, 끊김 중 파일) 용량 상한(MiB)")
    args = parser.parse_args()
    if not args.key:
        parser.error("--key 또는 AGENT_KEY가 필요합니다")
    if args.spool_max_mb <= 0:
        parser.error("--spool-max-mb는 양수여야 합니다")
    logging.basicConfig(level=logging.INFO, format=f"%(asctime)s [{args.device}] %(message)s")
    Agent(
        args.root or Path("T_drive") / args.device,
        Client(args.server, args.device, args.key, args.cafile),
        args.state or Path(".agent_state") / f"{args.device}.json",
        tmp_settle=args.tmp_settle,
        spool_max_bytes=args.spool_max_mb * 1024 * 1024,
    ).run()


if __name__ == "__main__":
    main()
