import json
import logging
import os
import re
import time
import uuid
from datetime import timedelta

from django.contrib.auth.decorators import login_not_required
from django.db import IntegrityError, transaction
from django.http import JsonResponse
from django.utils import timezone
from django.views.decorators.csrf import csrf_exempt
from django.views.decorators.http import require_POST

from . import storage
from .auth import authenticate
from .models import Event
from .tasks import process_device

log = logging.getLogger(__name__)
SHA = re.compile(r"[0-9a-f]{64}")


def error(status, message):
    return JsonResponse({"error": message}, status=status)


def valid_path(path: str) -> bool:
    if not path or len(path) > 1024 or "\0" in path or "\\" in path:
        return False
    return all(part not in ("", ".", "..") for part in path.split("/"))


@csrf_exempt
@login_not_required
@require_POST
def events(request):
    device = authenticate(request)
    if device is None:
        return error(401, "authentication failed")

    q = request.GET
    kind, path = q.get("kind", ""), q.get("path", "")
    sha, base = q.get("sha256", ""), q.get("base_sha256", "")
    try:
        event_id = uuid.UUID(q.get("event_id", ""))
    except ValueError:
        return error(400, "bad event_id")
    if kind not in Event.Kind.values or not valid_path(path):
        return error(400, "bad kind or path")
    body = request.body
    staged = q.get("staged", "")  # 큰 파일: 미리 올린 조각의 해시
    has_content = kind in (Event.Kind.UPSERT, Event.Kind.APPEND)
    if has_content:
        if not SHA.fullmatch(sha) or (staged and not SHA.fullmatch(staged)):
            return error(400, "bad sha256")
        if kind == Event.Kind.UPSERT and (staged or storage.sha256(body)) != sha:
            return error(400, "bad sha256")
    if kind == Event.Kind.APPEND:
        if not SHA.fullmatch(base):
            return error(400, "bad base_sha256")
        # 순서 중요: 대기 중 → 저장됨 순으로 확인해야 그 사이 처리가 끝나도 놓치지 않는다.
        known = (
            device.events.filter(status=Event.Status.PENDING, sha256=base).exists()
            or storage.blob_path(base).exists()
        )
        if not known:
            return error(409, "unknown base, send full file")

    existing = device.events.filter(event_id=event_id).first()
    if existing is None:
        size = len(body)
        if has_content:
            spool = storage.spool_path(device.name, event_id)
            if staged:
                part = storage.part_path(device.name, staged)
                if not part.exists() or storage.file_sha256(part) != staged:
                    return error(422, "staged upload incomplete or changed")
                size = part.stat().st_size
                spool.parent.mkdir(parents=True, exist_ok=True)
                os.replace(part, spool)
            else:
                storage.write_atomic(spool, body)
        try:
            with transaction.atomic():
                Event.objects.create(
                    device=device,
                    event_id=event_id,
                    kind=kind,
                    path=path,
                    sha256=sha,
                    base_sha256=base,
                    payload_size=size,
                )
        except IntegrityError:
            pass  # 같은 요청이 동시에 두 번 들어온 경우
    # 중복 요청이어도 다시 발행한다: 직전에 브로커 발행이 실패했을 수 있고, 태스크는 멱등이다.
    process_device.delay(device.pk)
    return JsonResponse({"accepted": True, "duplicate": existing is not None}, status=202)


@csrf_exempt
@login_not_required
@require_POST
def chunks(request):
    """큰 파일을 조각으로 받는다. 같은 offset을 다시 보내도 결과가 같다."""
    device = authenticate(request)
    if device is None:
        return error(401, "authentication failed")
    payload, offset = request.GET.get("payload", ""), request.GET.get("offset", "")
    if not SHA.fullmatch(payload) or not offset.isdecimal():
        return error(400, "bad payload or offset")
    part, offset = storage.part_path(device.name, payload), int(offset)
    part.parent.mkdir(parents=True, exist_ok=True)
    if offset == 0:
        # 중간에 포기된 업로드 정리
        for old in part.parent.glob(f"{device.name}-*"):
            if old.stat().st_mtime < time.time() - 86400:
                old.unlink(missing_ok=True)
    elif not part.exists() or part.stat().st_size < offset:
        return error(409, "missing earlier chunk")
    with open(part, "r+b" if offset else "wb") as f:
        f.seek(offset)
        f.write(request.body)
        f.truncate()
    return JsonResponse({"ok": True})


@csrf_exempt
@login_not_required
@require_POST
def heartbeat(request):
    device = authenticate(request)
    if device is None:
        return error(401, "authentication failed")
    try:
        data = json.loads(request.body)
        device.host = str(data.get("host", ""))[:255]
        device.agent_pending = max(0, int(data.get("pending", 0)))
        device.agent_error = str(data.get("error", ""))[:500]
    except (ValueError, TypeError, AttributeError):
        return error(400, "bad body")
    device.last_seen = timezone.now()
    device.save(update_fields=["host", "agent_pending", "agent_error", "last_seen"])
    # 자가 복구: 브로커 장애 등으로 남은 이벤트가 있으면 다시 발행
    stale = timezone.now() - timedelta(seconds=30)
    if device.events.filter(status=Event.Status.PENDING, received_at__lt=stale).exists():
        process_device.delay(device.pk)
    # 단방향 통신이라 서버가 먼저 알릴 수 없다. 재전송이 필요한 경로를 응답에 실어 보낸다.
    resend = list(device.unresolved_failures().values_list("path", flat=True)[:100])
    return JsonResponse({"ok": True, "epoch": str(device.epoch), "resend": resend})
