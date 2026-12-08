"""로그인 시도 제한: 같은 IP·아이디로 5번 틀리면 5분 동안 막는다."""

import hashlib

from django.contrib.auth.forms import AuthenticationForm
from django.core.cache import cache
from django.core.exceptions import ValidationError

MAX_FAILURES, LOCK_SECONDS = 5, 300


class LimitedAuthenticationForm(AuthenticationForm):
    def clean(self):
        who = f"{self.request.META.get('REMOTE_ADDR')}:{self.cleaned_data.get('username')}"
        key = "login:" + hashlib.sha256(who.encode()).hexdigest()
        failures = cache.get(key, 0)
        if failures >= MAX_FAILURES:
            raise ValidationError("로그인 시도가 너무 많습니다. 5분 뒤에 다시 시도해 주세요.", code="locked")
        try:
            data = super().clean()
        except ValidationError:
            cache.set(key, failures + 1, LOCK_SECONDS)
            raise
        cache.delete(key)
        return data
