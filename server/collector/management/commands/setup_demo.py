import os

from django.contrib.auth.models import User
from django.core.management.base import BaseCommand

from collector.models import Device


class Command(BaseCommand):
    help = "환경 변수의 장비 키와 대시보드 계정을 등록한다."

    def handle(self, *args, **options):
        for pair in filter(None, os.environ.get("DEVICE_KEYS", "").split(",")):
            name, key = pair.split(":", 1)
            Device.objects.update_or_create(name=name, defaults={"api_key": key})
        username, password = os.environ.get("DASHBOARD_USER"), os.environ.get("DASHBOARD_PASSWORD")
        if username and password and not User.objects.filter(username=username).exists():
            User.objects.create_user(username, password=password)
