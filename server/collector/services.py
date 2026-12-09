"""버전 이력을 바꾸는 유일한 곳. 호출자는 장비 행 잠금(select_for_update)을 잡고 있어야 한다."""

import gzip
import zlib

from django.db import transaction

from . import storage
from .models import Device, Event, Node, Version


# 재시도해도 읽을 수 없는 오류. OSError로 두면 재시도만 반복하며 장비의 처리 줄이 막힌다.
CORRUPT = (gzip.BadGzipFile, EOFError, zlib.error)


class BadEvent(Exception):
    """재시도해도 성공할 수 없는 이벤트."""


def add_version(node, action, actor, sha="", size=0, source=None):
    last = node.versions.first()
    node.deleted = action == Version.Action.DELETED
    node.save(update_fields=["deleted"])
    return Version.objects.create(
        node=node,
        number=last.number + 1 if last else 1,
        action=action,
        sha256=sha,
        size=size,
        source=source,
        actor=actor,
    )


def make_directory(node, actor):
    if not node.is_dir and not node.deleted and node.versions.exists():
        add_version(node, Version.Action.DELETED, actor)
    node.is_dir, node.deleted = True, False
    node.save(update_fields=["is_dir", "deleted"])


def ensure_node(device, path, is_dir, actor=None):
    """상위 폴더까지 만들어 두어 어떤 순서로 도착해도 트리가 이어진다."""
    parts = path.split("/")
    for i in range(1, len(parts)):
        parent, _ = Node.objects.get_or_create(device=device, path="/".join(parts[:i]), defaults={"is_dir": True})
        make_directory(parent, actor or device.name)
    node, _ = Node.objects.get_or_create(device=device, path=path, defaults={"is_dir": is_dir})
    return node


def apply_event(event):
    device = event.device
    if event.kind == Event.Kind.MKDIR:
        node = ensure_node(device, event.path, is_dir=True)
        make_directory(node, device.name)
        return
    if event.kind == Event.Kind.RMDIR:
        Node.objects.filter(device=device, path=event.path, is_dir=True).update(deleted=True)
        return
    if event.kind == Event.Kind.DELETE:
        node = Node.objects.filter(device=device, path=event.path, is_dir=False).first()
        if node and not node.deleted:
            add_version(node, Version.Action.DELETED, device.name)
        return

    size = _store_content(event)
    node = ensure_node(device, event.path, is_dir=False)
    if node.is_dir:
        # 장비에서 이 경로가 파일이면 하위 항목은 이미 사라졌다.
        # OS가 개별 삭제 알림을 생략해도 부모와 같은 트랜잭션에서 이력을 닫는다.
        children = device.nodes.filter(path__startswith=node.path + "/", deleted=False)
        for child in children.filter(is_dir=False).iterator():
            add_version(child, Version.Action.DELETED, device.name)
        children.filter(is_dir=True).update(deleted=True)
    node.is_dir = False
    node.save(update_fields=["is_dir"])
    last = node.versions.first()
    # node.deleted는 폴더 전환 때 지워지므로 마지막 버전의 동작으로 살아 있는지 판단한다
    alive = bool(last) and last.action != Version.Action.DELETED
    if alive and last.sha256 == event.sha256:
        return  # 내용이 같은 덮어쓰기·재전송은 버전을 만들지 않는다
    action = Version.Action.MODIFIED if alive else Version.Action.CREATED
    add_version(node, action, device.name, sha=event.sha256, size=size)


def _store_content(event) -> int:
    """이벤트의 최종 내용을 저장소에 넣고 크기를 돌려준다."""
    if storage.blob_path(event.sha256).exists():  # 이미 가진 내용, 또는 직전 시도에서 저장 완료
        try:
            return storage.blob_size(event.sha256)
        except CORRUPT:
            storage.blob_path(event.sha256).unlink()  # 손상본은 버리고 업로드 원본으로 다시 저장
    spool = storage.spool_path(event.device.name, event.event_id)
    if not spool.exists():
        raise BadEvent("업로드 원본이 없습니다")
    sources = []
    if event.kind == Event.Kind.APPEND:
        # 현재 버전이 아니라 Agent가 알고 있는 내용(base)에 붙인다. 롤백 직후에도 파일이 섞이지 않는다.
        if not storage.blob_path(event.base_sha256).exists():
            raise BadEvent("이어쓰기 기준 내용이 없습니다")
        # ponytail: 버전마다 전체 파일을 (압축해) 저장한다. 로그가 아주 커지면 델타 체인이나 보존 정책이 필요하다.
        sources.append(storage.open_blob(event.base_sha256))
    sources.append(spool.open("rb"))
    try:
        if not storage.put_blob(sources, event.sha256):
            raise BadEvent("해시가 일치하지 않습니다")
    except CORRUPT:
        raise BadEvent("저장된 기준 내용이 손상되었습니다")
    finally:
        for source in sources:
            source.close()
    return storage.blob_size(event.sha256)


@transaction.atomic
def rollback(node_id, version_id, actor):
    node = Node.objects.get(pk=node_id)
    Device.objects.select_for_update().get(pk=node.device_id)  # Celery 반영과 겹치지 않게
    node.refresh_from_db()
    source = node.versions.exclude(sha256="").get(pk=version_id)
    if node.is_dir and Node.objects.filter(device=node.device, path__startswith=node.path + "/", deleted=False).exists():
        raise BadEvent("하위 항목이 있는 폴더는 파일로 롤백할 수 없습니다. 먼저 하위 항목을 삭제해 주세요.")
    parents = [node.path.rsplit("/", i)[0] for i in range(1, node.path.count("/") + 1)]
    if Node.objects.filter(device=node.device, path__in=parents, is_dir=False, deleted=False).exists():
        raise BadEvent("상위 경로가 현재 파일이라 롤백할 수 없습니다.")
    ensure_node(node.device, node.path, is_dir=False, actor=actor)  # 삭제된 상위 폴더 되살리기
    node.is_dir = False
    node.save(update_fields=["is_dir"])
    return add_version(node, Version.Action.ROLLBACK, actor, sha=source.sha256, size=source.size, source=source)
