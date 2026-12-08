"""Agent 인증: 장비별 키로 (시각, 메서드, 경로+쿼리, 본문 해시)를 HMAC-SHA256 서명한다."""

import hashlib
import hmac
import time

from django.conf import settings

from .models import Device


def sign(key: str, timestamp: str, method: str, full_path: str, body: bytes) -> str:
    message = "\n".join([timestamp, method, full_path, hashlib.sha256(body).hexdigest()])
    return hmac.new(key.encode(), message.encode(), hashlib.sha256).hexdigest()


def authenticate(request):
    timestamp = request.headers.get("X-Timestamp", "")
    device = Device.objects.filter(name=request.headers.get("X-Device", "")).first()
    if device is None or not timestamp.isdecimal():
        return None
    if abs(time.time() - int(timestamp)) > settings.HMAC_MAX_SKEW_SECONDS:
        return None
    expected = sign(device.api_key, timestamp, request.method, request.get_full_path(), request.body)
    given = request.headers.get("X-Signature", "")
    return device if hmac.compare_digest(expected.encode(), given.encode()) else None
