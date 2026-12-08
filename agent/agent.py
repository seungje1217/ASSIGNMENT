"""장비 PC Agent: 폴더를 감시해 변경분을 Data Server로 보낸다(단방향 HTTP).

설계
- watchdog 이벤트는 "이 경로를 다시 보라"는 신호로만 쓴다. 무엇을 보낼지는 보낼 시점의
  실제 파일과 마지막으로 서버가 받은 상태를 비교해 정한다.
- 파일 내용을 따로 쌓아 두지 않는다(장비 PC 용량 제약). 상태 파일에는 해시·크기만 남긴다.
- 서버가 202로 받은 뒤에야 상태를 갱신하므로, 끊겨 있던 변경은 복구 후 다시 보낸다.
"""

import argparse
import hashlib
import hmac
import json
import logging
import os
import socket
import ssl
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

log = logging.getLogger("agent")
IGNORED = {".DS_Store", "Thumbs.db"}
CHUNK_SIZE = 4 * 1024 * 1024  # 이보다 크면 나눠 보낸다


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def hash_file(path, size, split):
    """파일의 앞 size바이트를 한 번만 읽어 (전체, 앞 split바이트, 나머지) 해시를 구한다."""
    full, head, tail = hashlib.sha256(), hashlib.sha256(), hashlib.sha256()
    position = 0
    with open(path, "rb") as f:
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
    def __init__(self, root, client, state_file, settle=1.0, tmp_settle=5.0, max_wait=10.0):
        self.root, self.client, self.state_file = Path(root).resolve(), client, Path(state_file)
        self.settle, self.tmp_settle, self.max_wait = settle, tmp_settle, max_wait
        # rel -> None(폴더) | {"sha", "size", "mtime"}
        self.state = json.loads(self.state_file.read_text()) if self.state_file.exists() else {}
        self.dirty = {}  # rel -> [처음 감지 시각, 마지막 감지 시각]
        self.lock = threading.Lock()
        self.error = ""
        self.chunk_size = CHUNK_SIZE
        self.epoch_file = self.state_file.with_suffix(".epoch")
        self.requests = []  # 서버가 heartbeat 응답으로 보낸 (epoch, 재전송 경로)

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
                # .tmp는 생성·삭제가 잦다. 더 오래 지켜보고, 그 전에 사라지면 보내지 않는다.
                # 단, 계속 갱신되며 남아 있는 파일은 3 * max_wait마다 한 번은 보낸다.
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
        if not self.root.is_dir():
            return
        for rel in self.due(time.monotonic()):
            with self.lock:
                entry = self.dirty.pop(rel)
            try:
                self.sync(rel)
                self.error = ""
            except (OSError, RuntimeError) as e:
                with self.lock:
                    self.dirty.setdefault(rel, entry)  # 다음 주기에 재시도
                self.error = f"{rel}: {e}"[:300]
                log.warning("전송 보류 %s", self.error)
                if isinstance(e, urllib.error.URLError):
                    return  # 서버에 닿지 않으면 나머지도 다음에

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
        self.save()

    def sync_file(self, rel, path):
        before = path.stat()
        known = self.state.get(rel)
        size = before.st_size
        split = known["size"] if known and 0 < known["size"] < size else 0
        digest, head, tail = hash_file(path, size, split)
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
        self.state[rel] = {"sha": digest, "size": size, "mtime": before.st_mtime_ns}
        self.save()

    def upload(self, kind, rel, path, start, end, payload_sha, sha, base=""):
        """파일의 [start, end) 구간을 보낸다. 크면 조각으로 올린 뒤 이벤트를 확정한다."""
        with open(path, "rb") as f:
            f.seek(start)
            if end - start <= self.chunk_size:
                data = f.read(end - start)
                if sha256(data) != payload_sha:
                    raise RuntimeError("보내는 동안 내용이 바뀌었습니다")
                return self.send(kind, rel, body=data, sha=sha, base=base)
            for offset in range(0, end - start, self.chunk_size):
                status = self.client.put_chunk(payload_sha, offset, f.read(min(self.chunk_size, end - start - offset)))
                if status != 200:
                    raise RuntimeError(f"조각 전송 실패 {status}")
        return self.send(kind, rel, size=end - start, sha=sha, base=base, staged=payload_sha)

    def save(self):
        self.state_file.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.state_file.with_suffix(".new")
        tmp.write_text(json.dumps(self.state))
        os.replace(tmp, self.state_file)

    def heartbeat_forever(self, interval, stop):
        while not stop.is_set():
            body = json.dumps({"host": socket.gethostname(), "pending": len(self.dirty), "error": self.error})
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
    parser = argparse.ArgumentParser(description="장비 데이터 수집 Agent")
    parser.add_argument("--device", required=True, help="장비 이름 (예: eqA)")
    parser.add_argument("--root", help="감시 폴더 (기본: T_drive/<장비>)")
    parser.add_argument("--server", default="http://127.0.0.1:8000")
    parser.add_argument("--key", default=os.environ.get("AGENT_KEY"), help="장비 API 키 (또는 AGENT_KEY)")
    parser.add_argument("--state", help="상태 파일 (기본: .agent_state/<장비>.json)")
    parser.add_argument("--cafile", help="HTTPS 서버의 인증서(사설 인증서일 때)")
    parser.add_argument("--tmp-settle", type=float, default=5.0, help=".tmp 안정화 대기(초)")
    args = parser.parse_args()
    if not args.key:
        parser.error("--key 또는 AGENT_KEY가 필요합니다")
    logging.basicConfig(level=logging.INFO, format=f"%(asctime)s [{args.device}] %(message)s")
    Agent(
        args.root or Path("T_drive") / args.device,
        Client(args.server, args.device, args.key, args.cafile),
        args.state or Path(".agent_state") / f"{args.device}.json",
        tmp_settle=args.tmp_settle,
    ).run()


if __name__ == "__main__":
    main()
