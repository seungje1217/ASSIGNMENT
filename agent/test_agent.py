import os
import tempfile
import threading
import time
import unittest
import urllib.error
from pathlib import Path
from unittest.mock import patch

from agent import Agent


class FakeClient:
    def __init__(self):
        self.sent, self.status, self.chunks = [], 202, {}

    def send(self, kind, rel, body=b"", sha="", base="", staged=""):
        if staged:
            body = bytes(self.chunks.pop(staged))
        self.sent.append((kind, rel, body))
        return self.status

    def post(self, path, body=b""):
        return 503, b""  # heartbeat

    def put_chunk(self, payload_sha, offset, data):
        part = self.chunks.setdefault(payload_sha, bytearray())
        part[offset:] = data
        return 200


class AgentTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name) / "eqA"
        self.root.mkdir()
        self.client = FakeClient()
        self.agent = self.new_agent()

    def new_agent(self):
        return Agent(self.root, self.client, Path(self.tmp.name) / "state.json", settle=0, tmp_settle=0)

    def cycle(self):
        self.client.sent.clear()
        self.agent.scan()
        self.agent.flush()
        return self.client.sent

    def test_directory_replacement_forgets_children_without_delete_notifications(self):
        directory = self.root / "a"
        directory.mkdir()
        child = directory / "log"
        child.write_bytes(b"same")
        self.cycle()
        child.unlink()
        directory.rmdir()
        directory.write_bytes(b"replacement")
        self.agent.mark("a")
        self.agent.flush()
        self.assertNotIn("a/log", self.agent.state)
        directory.unlink()
        directory.mkdir()
        child.write_bytes(b"same")
        self.assertIn(("upsert", "a/log", b"same"), self.cycle())

    def test_create_append_overwrite_delete(self):
        f = self.root / "log.txt"
        f.write_bytes(b"one\n")
        self.assertEqual(self.cycle(), [("upsert", "log.txt", b"one\n")])
        f.write_bytes(b"one\ntwo\n")
        self.assertEqual(self.cycle(), [("append", "log.txt", b"two\n")])
        f.write_bytes(b"zzz\n")
        self.assertEqual(self.cycle(), [("upsert", "log.txt", b"zzz\n")])
        f.unlink()
        self.assertEqual(self.cycle(), [("delete", "log.txt", b"")])

    def test_short_lived_tmp_content_and_delete_are_sent(self):
        f = self.root / "scan.tmp"
        f.write_text("1 2 3")
        self.agent.mark("scan.tmp")
        f.unlink()
        self.agent.mark("scan.tmp")
        self.agent.flush()
        self.assertEqual(self.client.sent, [("upsert", "scan.tmp", b"1 2 3"), ("delete", "scan.tmp", b"")])

    def test_tmp_snapshots_survive_failure_restart_and_recreation(self):
        f = self.root / "scan.tmp"
        for data in (b"first", b"second"):
            f.write_bytes(data)
            self.agent.mark("scan.tmp")
            f.unlink()
            self.agent.mark("scan.tmp")
        self.client.status = 500
        self.agent.flush()
        self.assertEqual(self.agent.snapshots.count(), 4)
        self.agent = self.new_agent()
        self.client.status = 202
        self.client.sent.clear()
        self.agent.flush()
        self.assertEqual(self.client.sent, [("upsert", "scan.tmp", b"first"), ("delete", "scan.tmp", b""),
                                           ("upsert", "scan.tmp", b"second"), ("delete", "scan.tmp", b"")])
        self.assertEqual(self.agent.snapshots.count(), 0)

    def test_tmp_disk_limit_reports_error_and_preserves_queued_content(self):
        self.agent.snapshots.max_bytes = 4
        f = self.root / "scan.tmp"
        f.write_bytes(b"1234")
        self.agent.mark("scan.tmp")
        f.write_bytes(b"5678")
        self.agent.mark("scan.tmp")
        self.assertIn("상한", self.agent.capture_error)
        self.assertEqual(self.agent.snapshots.count(), 1)
        self.assertEqual(sum(p.stat().st_size for p in self.agent.snapshots.directory.glob("snapshot-*")), 4)
        self.agent.flush()  # 큐에 못 담은 최신 내용은 원본에서 직접 보낸다
        self.assertEqual(self.client.sent, [("upsert", "scan.tmp", b"1234"), ("upsert", "scan.tmp", b"5678")])
        self.assertEqual(self.agent.capture_error, "")

    def test_tmp_event_limit_also_bounds_empty_snapshots_and_deletions(self):
        self.agent.snapshots.max_events = 2
        f = self.root / "scan.tmp"
        f.write_bytes(b"")
        self.agent.mark("scan.tmp")
        f.unlink()
        self.agent.mark("scan.tmp")
        f.write_bytes(b"")
        self.agent.mark("scan.tmp")
        self.assertEqual(self.agent.snapshots.count(), 2)
        self.assertIn("이벤트 상한", self.agent.capture_error)

    def test_large_tmp_snapshot_uses_chunk_upload(self):
        self.agent.chunk_size = 4
        f = self.root / "big.tmp"
        f.write_bytes(b"0123456789")
        self.agent.mark("big.tmp")
        f.unlink()
        self.agent.flush()
        self.assertEqual(self.client.sent, [("upsert", "big.tmp", b"0123456789"), ("delete", "big.tmp", b"")])

    def test_constantly_updated_tmp_is_still_backed_up(self):
        agent = Agent(self.root, self.client, Path(self.tmp.name) / "s2.json")
        f = self.root / "LCOUNT.tmp"
        with patch("agent.time.monotonic") as clock:
            for second in range(0, 62, 2):
                clock.return_value = 1000.0 + second
                f.write_text("x" * (second + 1))
                agent.mark("LCOUNT.tmp")
                agent.flush()
        self.assertGreaterEqual(len(self.client.sent), 1)

    def test_empty_dir_and_spaces(self):
        (self.root / "archive").mkdir()
        (self.root / "batch 01").mkdir()
        (self.root / "batch 01" / "a b.csv").write_text("x")
        kinds = {(k, r) for k, r, _ in self.cycle()}
        self.assertEqual(kinds, {("mkdir", "archive"), ("mkdir", "batch 01"), ("upsert", "batch 01/a b.csv")})

    def test_directory_with_tmp_suffix_is_still_synchronized(self):
        directory = self.root / "folder.tmp"
        directory.mkdir()
        self.assertEqual(self.cycle(), [("mkdir", "folder.tmp", b"")])
        directory.rmdir()
        self.assertEqual(self.cycle(), [("rmdir", "folder.tmp", b"")])

    def test_failed_send_is_retried_and_offline_delete_survives_restart(self):
        (self.root / "a.csv").write_text("1")
        self.client.status = 500
        self.cycle()
        self.client.status = 202
        self.assertEqual([k for k, _, _ in self.cycle()], ["upsert"])
        (self.root / "a.csv").unlink()  # Agent가 꺼진 사이 삭제
        self.agent = self.new_agent()
        self.assertEqual([k for k, _, _ in self.cycle()], ["delete"])

    def test_large_file_is_sent_in_chunks(self):
        self.agent.chunk_size = 4
        (self.root / "big.bin").write_bytes(b"0123456789")
        self.assertEqual(self.cycle(), [("upsert", "big.bin", b"0123456789")])
        (self.root / "big.bin").write_bytes(b"0123456789abcdefgh")
        self.assertEqual(self.cycle(), [("append", "big.bin", b"abcdefgh")])

    def test_server_can_ask_for_resend_and_full_resync(self):
        (self.root / "a.csv").write_bytes(b"1")
        self.cycle()
        self.agent.requests.append(("epoch-1", ["a.csv"]))
        self.assertEqual(self.cycle(), [("upsert", "a.csv", b"1")])
        self.agent.requests.append(("epoch-2", []))  # 서버 DB가 새로 만들어짐
        self.assertEqual(self.cycle(), [("upsert", "a.csv", b"1")])

    def test_symlink_outside_root_is_not_uploaded(self):
        secret = Path(self.tmp.name) / "secret.txt"
        secret.write_text("secret")
        (self.root / "link.txt").symlink_to(secret)
        self.assertEqual(self.cycle(), [])

    def test_tracked_file_replaced_by_symlink_does_not_upload_target(self):
        tracked = self.root / "result.csv"
        tracked.write_bytes(b"original")
        self.cycle()
        secret = Path(self.tmp.name) / "secret.txt"
        secret.write_bytes(b"secret")
        tracked.unlink()
        tracked.symlink_to(secret)
        self.assertEqual(self.cycle(), [("delete", "result.csv", b"")])

    def test_tracked_parent_replaced_by_symlink_does_not_upload_target(self):
        parent = self.root / "folder"
        parent.mkdir()
        (parent / "a.csv").write_bytes(b"original")
        self.cycle()
        (parent / "a.csv").unlink()
        parent.rmdir()
        outside = Path(self.tmp.name) / "outside"
        outside.mkdir()
        (outside / "a.csv").write_bytes(b"secret")
        parent.symlink_to(outside, target_is_directory=True)
        self.assertEqual(self.cycle(), [("delete", "folder/a.csv", b""), ("rmdir", "folder", b"")])

    def test_link_swap_between_hashing_and_upload_is_blocked(self):
        from agent import hash_file
        tracked = self.root / "result.csv"
        tracked.write_bytes(b"original")
        secret = Path(self.tmp.name) / "secret.txt"
        secret.write_bytes(b"secret")
        def swap(*args):
            result = hash_file(*args)
            tracked.unlink()
            tracked.symlink_to(secret)
            return result
        with patch("agent.hash_file", side_effect=swap):
            self.cycle()
        self.assertEqual(self.client.sent, [])

    def test_tmp_bigger_than_queue_is_sent_from_source(self):
        self.agent.snapshots.max_bytes = 4
        self.agent.chunk_size = 4
        (self.root / "big.tmp").write_bytes(b"0123456789")
        self.assertEqual(self.cycle(), [("upsert", "big.tmp", b"0123456789")])

    def test_rejected_tmp_does_not_block_other_files(self):
        send = self.client.send
        self.client.send = lambda kind, rel, **kw: 400 if rel == "bad.tmp" else send(kind, rel, **kw)
        (self.root / "bad.tmp").write_bytes(b"1")
        (self.root / "data.csv").write_bytes(b"2")
        self.assertEqual(self.cycle(), [("upsert", "data.csv", b"2")])
        self.assertIn("bad.tmp", self.agent.error)
        self.assertEqual(self.agent.snapshots.count(), 1)

    def test_appending_tmp_keeps_one_snapshot(self):
        f = self.root / "grow.tmp"
        for i in range(1, 6):
            f.write_bytes(b"x" * i)
            self.agent.mark("grow.tmp")
        self.assertEqual(self.agent.snapshots.count(), 1)
        self.agent.flush()
        self.assertEqual(self.client.sent, [("upsert", "grow.tmp", b"xxxxx")])

    def test_overwrites_while_offline_are_all_delivered(self):
        f = self.root / "a.csv"
        f.write_bytes(b"v0")
        self.cycle()
        online = self.client.send
        def offline(*args, **kwargs):
            raise urllib.error.URLError("down")
        self.client.send = offline
        for data in (b"v1", b"v2"):
            f.write_bytes(data)
            os.utime(f, ns=(1, len(data) + data[-1]))
            self.cycle()
        f.unlink()
        self.cycle()
        self.client.send = online
        self.assertEqual(self.cycle(), [("upsert", "a.csv", b"v1"), ("upsert", "a.csv", b"v2"),
                                        ("delete", "a.csv", b"")])

    def test_interrupted_chunk_upload_resumes(self):
        self.agent.chunk_size = 4
        put, offsets = self.client.put_chunk, []
        def flaky(payload, offset, data):
            offsets.append(offset)
            if offsets == [0, 4]:
                raise urllib.error.URLError("down")
            return put(payload, offset, data)
        self.client.put_chunk = flaky
        self.agent.snapshots.max_bytes = 0  # 원본에서 보내는 경로만 본다
        (self.root / "big.bin").write_bytes(b"0123456789")
        self.cycle()
        self.assertEqual(self.cycle(), [("upsert", "big.bin", b"0123456789")])
        self.assertEqual(offsets, [0, 4, 4, 8])

    def test_state_journal_survives_restart_and_torn_line(self):
        (self.root / "a.csv").write_bytes(b"1")
        (self.root / "b.csv").write_bytes(b"2")
        self.cycle()
        with open(self.agent.journal, "a") as f:
            f.write('["half')
        self.agent = self.new_agent()
        self.assertEqual(self.cycle(), [])
        self.assertFalse(self.agent.journal.exists())

    def test_real_watcher_reports_changes(self):
        """가짜 서버만 두고 실제 OS의 파일 알림으로 생성·수정·삭제와 짧은 .tmp를 확인한다."""
        agent = Agent(self.root, self.client, Path(self.tmp.name) / "run.json", settle=0.3, tmp_settle=0.3)
        stop = threading.Event()
        thread = threading.Thread(target=agent.run, args=(stop,), kwargs={"rescan_interval": 3600})
        thread.start()
        self.addCleanup(thread.join, 10)
        self.addCleanup(stop.set)

        def wait_for(expected):
            deadline = time.monotonic() + 10
            while expected not in self.client.sent and time.monotonic() < deadline:
                time.sleep(0.05)
            self.assertIn(expected, self.client.sent)

        time.sleep(1)  # 감시 시작
        f = self.root / "a.csv"
        f.write_bytes(b"1")
        wait_for(("upsert", "a.csv", b"1"))
        f.write_bytes(b"22")
        wait_for(("upsert", "a.csv", b"22"))
        f.unlink()
        wait_for(("delete", "a.csv", b""))
        t = self.root / "scan.tmp"
        t.write_bytes(b"123")
        time.sleep(0.1)
        t.unlink()
        wait_for(("upsert", "scan.tmp", b"123"))
        wait_for(("delete", "scan.tmp", b""))

    def test_missing_root_does_not_delete_everything(self):
        (self.root / "a.csv").write_text("1")
        self.cycle()
        self.root.rename(self.root.with_name("gone"))
        self.assertEqual(self.cycle(), [])


if __name__ == "__main__":
    unittest.main()
