import uuid

from django.db import models
from django.db.models import Exists, OuterRef


class Device(models.Model):
    name = models.CharField(max_length=64, unique=True)
    # HMAC 검증에는 원본 키가 필요해 해시로 저장할 수 없다. 운영에서는 DB 컬럼 암호화 대상.
    api_key = models.CharField(max_length=128)
    last_seen = models.DateTimeField(null=True, blank=True)
    host = models.CharField(max_length=255, blank=True)
    agent_pending = models.PositiveIntegerField(default=0)
    agent_error = models.CharField(max_length=500, blank=True)
    # 서버 DB를 새로 만들면 값이 바뀐다. Agent는 이를 보고 전부 다시 보낸다.
    epoch = models.UUIDField(default=uuid.uuid4, editable=False)

    class Meta:
        ordering = ["name"]

    def unresolved_failures(self):
        """처리에 실패했고 그 뒤로 같은 경로의 새 이벤트가 없는 것. 재전송이 오면 자연히 빠진다."""
        later = Event.objects.filter(device=OuterRef("device"), path=OuterRef("path"), id__gt=OuterRef("id"))
        return self.events.filter(status=Event.Status.FAILED).exclude(Exists(later))


class Node(models.Model):
    """장비 폴더 안의 파일 또는 디렉토리 하나."""

    device = models.ForeignKey(Device, on_delete=models.CASCADE, related_name="nodes")
    path = models.CharField(max_length=1024)  # 장비 루트 기준 상대 경로 ("batch 01/a.csv")
    is_dir = models.BooleanField(default=False)
    deleted = models.BooleanField(default=False)

    class Meta:
        constraints = [models.UniqueConstraint(fields=["device", "path"], name="uniq_node_path")]
        ordering = ["path"]


class Version(models.Model):
    """추가만 되는 이력. 가장 큰 number가 현재 활성 버전이다."""

    class Action(models.TextChoices):
        CREATED = "created", "생성"
        MODIFIED = "modified", "수정"
        DELETED = "deleted", "삭제"
        ROLLBACK = "rollback", "롤백"

    node = models.ForeignKey(Node, on_delete=models.CASCADE, related_name="versions")
    number = models.PositiveIntegerField()
    action = models.CharField(max_length=16, choices=Action.choices)
    sha256 = models.CharField(max_length=64, blank=True)  # 삭제 버전은 빈 값
    size = models.BigIntegerField(default=0)
    source = models.ForeignKey("self", null=True, blank=True, on_delete=models.PROTECT)  # 롤백 원본
    actor = models.CharField(max_length=150)  # 장비 이름 또는 대시보드 사용자
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        constraints = [models.UniqueConstraint(fields=["node", "number"], name="uniq_version_number")]
        ordering = ["-number"]


class Event(models.Model):
    """수신함(inbox). API는 여기에 적고 바로 202를 돌려주며, Celery가 id 순서대로 반영한다."""

    class Kind(models.TextChoices):
        UPSERT = "upsert", "전체 업로드"
        APPEND = "append", "이어쓰기"
        DELETE = "delete", "삭제"
        MKDIR = "mkdir", "폴더 생성"
        RMDIR = "rmdir", "폴더 삭제"

    class Status(models.TextChoices):
        PENDING = "pending", "대기"
        DONE = "done", "완료"
        FAILED = "failed", "실패"

    device = models.ForeignKey(Device, on_delete=models.CASCADE, related_name="events")
    event_id = models.UUIDField()
    kind = models.CharField(max_length=8, choices=Kind.choices)
    path = models.CharField(max_length=1024)
    sha256 = models.CharField(max_length=64, blank=True)  # 반영 후 파일 전체의 해시
    base_sha256 = models.CharField(max_length=64, blank=True)  # append의 기준 내용
    payload_size = models.BigIntegerField(default=0)  # 실제 전송된 바이트
    status = models.CharField(max_length=8, choices=Status.choices, default=Status.PENDING)
    error = models.CharField(max_length=500, blank=True)
    received_at = models.DateTimeField(auto_now_add=True)
    processed_at = models.DateTimeField(null=True, blank=True)

    class Meta:
        constraints = [models.UniqueConstraint(fields=["device", "event_id"], name="uniq_event")]
        indexes = [models.Index(fields=["device", "status", "id"])]
