import logging

from celery import shared_task
from django.db import DatabaseError, transaction
from django.utils import timezone

from . import storage
from .models import Device, Event
from .services import BadEvent, apply_event

log = logging.getLogger(__name__)


@shared_task(autoretry_for=(DatabaseError, OSError), retry_backoff=True, max_retries=10)
def process_device(device_id):
    """한 장비의 대기 이벤트를 수신 순서대로 반영한다.

    메시지가 중복·역순으로 와도 결과가 같다(멱등). 장비 행을 잠가 같은 장비는 한 워커만 처리한다.
    """
    while _process_next(device_id):
        pass


def _process_next(device_id) -> bool:
    with transaction.atomic():
        Device.objects.select_for_update().get(pk=device_id)
        event = (
            Event.objects.select_related("device")
            .filter(device_id=device_id, status=Event.Status.PENDING)
            .order_by("id")
            .first()
        )
        if event is None:
            return False
        try:
            with transaction.atomic():
                apply_event(event)
            event.status = Event.Status.DONE
        except BadEvent as e:
            log.error("event %s failed: %s", event.pk, e)
            event.status, event.error = Event.Status.FAILED, str(e)
        event.processed_at = timezone.now()
        event.save(update_fields=["status", "error", "processed_at"])
    storage.spool_path(event.device.name, event.event_id).unlink(missing_ok=True)
    return True
