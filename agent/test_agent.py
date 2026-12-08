import tempfile
import unittest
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

    def test_short_lived_tmp_is_not_sent(self):
        f = self.root / "scan.tmp"
        f.write_text("1 2 3")
        self.agent.mark("scan.tmp")
        f.unlink()
        self.agent.flush()
        self.assertEqual(self.client.sent, [])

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

    def test_missing_root_does_not_delete_everything(self):
        (self.root / "a.csv").write_text("1")
        self.cycle()
        self.root.rename(self.root.with_name("gone"))
        self.assertEqual(self.cycle(), [])


if __name__ == "__main__":
    unittest.main()
