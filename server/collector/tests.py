import shutil
import tempfile
import time
import uuid
from pathlib import Path
from urllib.parse import quote, urlencode

from django.contrib.auth.models import User
from django.test import TestCase, override_settings

from . import storage
from .auth import sign
from .models import Device, Event, Node
from .tasks import process_device


@override_settings(CELERY_TASK_ALWAYS_EAGER=True)
class PipelineTest(TestCase):
    def setUp(self):
        from config.celery import app

        app.conf.task_always_eager = True
        self.addCleanup(setattr, app.conf, "task_always_eager", False)
        tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, tmp)
        override = override_settings(STORAGE_ROOT=tmp)
        override.enable()
        self.addCleanup(override.disable)
        self.device = Device.objects.create(name="eqA", api_key="k")
        User.objects.create_user("admin", password="pw")

    def post(self, kind, path, body=b"", base="", key="k", ts=None, event_id=None, sha=None):
        query = {"event_id": str(event_id or uuid.uuid4()), "kind": kind, "path": path}
        if kind in ("upsert", "append"):
            query["sha256"] = sha or storage.sha256(body)
        if base:
            query["base_sha256"] = base
        url = "/api/events/?" + urlencode(query, quote_via=quote)
        ts = ts or str(int(time.time()))
        return self.client.post(
            url,
            data=body,
            content_type="application/octet-stream",
            headers={"X-Device": "eqA", "X-Timestamp": ts, "X-Signature": sign(key, ts, "POST", url, body)},
        )

    def history(self, path):
        return [(v.number, v.action) for v in Node.objects.get(path=path).versions.order_by("number")]

    def test_rejects_bad_credentials(self):
        self.assertEqual(self.post("upsert", "a.csv", b"1", key="wrong").status_code, 401)
        self.assertEqual(self.post("upsert", "a.csv", b"1", ts=str(int(time.time()) - 3600)).status_code, 401)
        self.assertEqual(Event.objects.count(), 0)

    def test_rejects_path_traversal(self):
        for path in ("../x", "/etc/passwd", "a//b", "a\\b"):
            self.assertEqual(self.post("upsert", path, b"1").status_code, 400, path)

    def test_versions_delete_rollback(self):
        self.post("upsert", "batch 01/a b.csv", b"v1")
        self.post("upsert", "batch 01/a b.csv", b"v2")
        self.post("upsert", "batch 01/a b.csv", b"v2")  # 같은 내용
        self.post("delete", "batch 01/a b.csv")
        node = Node.objects.get(path="batch 01/a b.csv")
        self.assertTrue(node.deleted)
        first = node.versions.order_by("number").first()

        self.client.login(username="admin", password="pw")
        self.assertEqual(self.client.post(f"/files/{node.pk}/rollback/", {"version": first.pk}).status_code, 302)
        node.refresh_from_db()
        self.assertFalse(node.deleted)
        latest = node.versions.first()
        self.assertEqual((latest.action, latest.source, latest.actor), ("rollback", first, "admin"))
        self.assertEqual(storage.read_blob(latest.sha256), b"v1")
        self.assertEqual(
            self.history(node.path), [(1, "created"), (2, "modified"), (3, "deleted"), (4, "rollback")]
        )

    def test_append_uses_agent_base_even_after_rollback(self):
        self.post("upsert", "log.txt", b"a\n")
        self.post("upsert", "log.txt", b"b\n")
        node = Node.objects.get(path="log.txt")
        self.client.login(username="admin", password="pw")
        self.client.post(f"/files/{node.pk}/rollback/", {"version": node.versions.order_by("number")[0].pk})
        full = b"b\nc\n"
        self.post("append", "log.txt", b"c\n", base=storage.sha256(b"b\n"), sha=storage.sha256(full))
        self.assertEqual(storage.read_blob(node.versions.first().sha256), full)

    def test_append_with_unknown_base_asks_for_full_file(self):
        response = self.post("append", "log.txt", b"c", base="0" * 64, sha="1" * 64)
        self.assertEqual(response.status_code, 409)

    def test_duplicate_request_and_task_are_idempotent(self):
        event_id = uuid.uuid4()
        self.post("upsert", "a.csv", b"1", event_id=event_id)
        self.assertTrue(self.post("upsert", "a.csv", b"1", event_id=event_id).json()["duplicate"])
        process_device(self.device.pk)
        self.assertEqual(self.history("a.csv"), [(1, "created")])

    def signed(self, url, body):
        ts = str(int(time.time()))
        return self.client.post(
            url,
            data=body,
            content_type="application/octet-stream",
            headers={"X-Device": "eqA", "X-Timestamp": ts, "X-Signature": sign("k", ts, "POST", url, body)},
        )

    def test_chunked_upload_is_verified_and_stored_compressed(self):
        data = b"measurement\n" * 1000
        sha = storage.sha256(data)

        def commit():
            query = {"event_id": str(uuid.uuid4()), "kind": "upsert", "path": "big.csv", "sha256": sha, "staged": sha}
            return self.signed("/api/events/?" + urlencode(query), b"")

        self.assertEqual(self.signed(f"/api/chunks/?payload={sha}&offset=0", data[:5000]).status_code, 200)
        self.assertEqual(commit().status_code, 422)  # 아직 덜 올라옴
        self.assertEqual(self.signed(f"/api/chunks/?payload={sha}&offset=9000", data[9000:]).status_code, 409)
        self.assertEqual(self.signed(f"/api/chunks/?payload={sha}&offset=5000", data[5000:]).status_code, 200)
        self.assertEqual(commit().status_code, 202)
        version = Node.objects.get(path="big.csv").versions.get()
        self.assertEqual((version.size, storage.read_blob(sha)), (len(data), data))
        self.assertLess(storage.blob_path(sha).stat().st_size, len(data) // 10)

    def test_failed_event_is_reported_until_resent(self):
        full = b"ab"
        self.post("upsert", "log.txt", b"a")
        storage.blob_path(storage.sha256(b"a")).write_bytes(b"corrupted")  # 서버 저장소 손상
        self.post("append", "log.txt", b"b", base=storage.sha256(b"a"), sha=storage.sha256(full))
        self.assertEqual(Event.objects.get(kind="append").status, "failed")
        self.assertEqual(self.signed("/api/heartbeat/", b"{}").json()["resend"], ["log.txt"])
        storage.blob_path(storage.sha256(full)).parent.mkdir(parents=True, exist_ok=True)
        storage.blob_path(storage.sha256(full)).write_bytes(b"corrupted too")
        self.post("upsert", "log.txt", full)
        self.assertEqual(storage.read_blob(storage.sha256(full)), full)
        self.assertEqual(self.signed("/api/heartbeat/", b"{}").json()["resend"], [])

    def test_dashboard_requires_login_and_renders(self):
        self.post("upsert", "d/a.csv", b"x,y")
        self.post("mkdir", "archive")
        self.assertRedirects(self.client.get("/"), "/login/?next=/")
        self.client.login(username="admin", password="pw")
        self.assertContains(self.client.get("/"), "archive")
        node = Node.objects.get(path="d/a.csv")
        self.assertContains(self.client.get(f"/files/{node.pk}/"), "x,y")
        download = self.client.get(f"/versions/{node.versions.first().pk}/download/")
        self.assertEqual(b"".join(download.streaming_content), b"x,y")
