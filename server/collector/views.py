from datetime import timedelta

from django.conf import settings
from django.db.models import Count, Exists, Max, OuterRef, Q
from django.http import Http404, HttpResponse, StreamingHttpResponse
from django.shortcuts import get_object_or_404, redirect, render
from django.utils import timezone
from django.utils.http import content_disposition_header
from django.views.decorators.http import require_POST

from . import services, storage
from .models import Device, Event, Node, Version

PREVIEW_BYTES = 4096


def device_status():
    online_after = timezone.now() - timedelta(seconds=settings.AGENT_OFFLINE_AFTER_SECONDS)
    devices = list(
        Device.objects.annotate(
            queued=Count("events", filter=Q(events__status=Event.Status.PENDING)),
            last_sync=Max("events__processed_at", filter=Q(events__status=Event.Status.DONE)),
        ).order_by("name")  # 집계 쿼리에는 Meta.ordering이 적용되지 않는다
    )
    for d in devices:
        d.online = bool(d.last_seen and d.last_seen > online_after)
        d.failed = d.unresolved_failures().count()
    return devices


def build_tree(device):
    root, by_path = [], {}
    nodes = device.nodes.annotate(has_file_history=Exists(Version.objects.filter(node_id=OuterRef("pk"))))
    for node in nodes:
        node.name, node.children = node.path.rsplit("/", 1)[-1], []
        node.ext = node.name.rsplit(".", 1)[-1].lower()[:4] if "." in node.name else ""
        by_path[node.path] = node
    for path in sorted(by_path, key=lambda p: p.split("/")):
        node = by_path[path]
        if node.is_dir and node.deleted and not node.has_file_history and not _has_history(node, by_path):
            continue  # 파일 이력이 없는 삭제 폴더는 숨긴다
        parent = by_path.get(path.rsplit("/", 1)[0]) if "/" in path else None
        (parent.children if parent else root).append(node)
    return root


def _has_history(directory, by_path):
    prefix = directory.path + "/"
    return any(not n.is_dir or n.has_file_history for p, n in by_path.items() if p.startswith(prefix))


def index(request):
    devices = device_status()
    for d in devices:
        d.tree = build_tree(d)
    stats = {
        "online": sum(d.online for d in devices),
        "files": Node.objects.filter(is_dir=False, deleted=False).count(),
        "versions": Version.objects.count(),
        "failed": sum(d.failed for d in devices),
    }
    unfinished = Event.objects.select_related("device").exclude(status=Event.Status.DONE).order_by("-id")[:10]
    return render(request, "index.html", {
        "devices": devices, "stats": stats, "recent": recent_changes(), "unfinished": unfinished,
    })


def recent_changes(limit=15):
    """최근 버전 목록. 전송 방식이 아니라 파일에 일어난 일(생성·수정·삭제·롤백)을 보여준다."""
    recent = list(Version.objects.select_related("node__device").order_by("-id")[:limit])
    appends = {
        (device, path, sha): size
        for device, path, sha, size in Event.objects.filter(
            kind=Event.Kind.APPEND, sha256__in=[v.sha256 for v in recent if v.sha256]
        ).values_list("device_id", "path", "sha256", "payload_size")
    }
    for v in recent:
        v.appended_bytes = appends.get((v.node.device_id, v.node.path, v.sha256))
    return recent


def renamed_from(node, first):
    """이름 변경은 삭제 + 생성으로 온다. 같은 내용이 10초 안에 지워진 파일이 있으면 이전 이름으로 추정한다."""
    near = (first.created_at - timedelta(seconds=10), first.created_at + timedelta(seconds=10))
    deletions = Version.objects.select_related("node").filter(
        node__device=node.device, action=Version.Action.DELETED, created_at__range=near
    ).exclude(node=node)
    for deletion in deletions[:50]:
        before = deletion.node.versions.filter(number__lt=deletion.number).exclude(sha256="").first()
        if before and before.sha256 == first.sha256:
            return deletion.node
    return None


def file_detail(request, node_id):
    node = get_object_or_404(Node.objects.select_related("device"), pk=node_id)
    versions = list(node.versions.select_related("source"))
    if not versions:
        raise Http404
    shown = None
    if request.GET.get("v", "").isdecimal():
        shown = next((v for v in versions if v.number == int(request.GET["v"]) and v.sha256), None)
    shown = shown or next((v for v in versions if v.sha256), None)
    preview = ""
    if shown:
        with storage.open_blob(shown.sha256) as f:
            head = f.read(PREVIEW_BYTES)
        text = head.decode("utf-8", errors="replace")
        if b"\0" in head or text.count("�") > 4:
            preview = "\n".join(f"{i:08x}  {head[i:i + 16].hex(' ')}" for i in range(0, min(len(head), 256), 16))
        else:
            preview = text
    return render(
        request,
        "file.html",
        {"node": node, "versions": versions, "current": versions[0] if versions else None,
         "shown": shown, "preview": preview, "previous": renamed_from(node, versions[-1])},
    )


def download(request, version_id):
    version = get_object_or_404(Version.objects.select_related("node"), pk=version_id)
    if not version.sha256:
        raise Http404
    def stream():
        with storage.open_blob(version.sha256) as f:
            yield from storage.iter_chunks(f)

    response = StreamingHttpResponse(stream(), content_type="application/octet-stream")
    response["Content-Length"] = version.size
    response["Content-Disposition"] = content_disposition_header(True, version.node.path.rsplit("/", 1)[-1])
    return response


@require_POST
def rollback(request, node_id):
    try:
        services.rollback(node_id, int(request.POST.get("version", "")), request.user.get_username())
    except services.BadEvent as e:
        return HttpResponse(str(e), status=409, content_type="text/plain; charset=utf-8")
    except (ValueError, Node.DoesNotExist, Version.DoesNotExist):
        raise Http404
    return redirect("file", node_id=node_id)
